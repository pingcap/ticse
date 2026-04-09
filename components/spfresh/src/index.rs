// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use slog_global::info;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::{
    DistanceMetric, Vector, VectorRef,
    childkey::ChildKey,
    fixup::processor::{DEFAULT_MAX_FIXUPS, FixupProcessor},
    kvstore::KvStore,
    partition::{KeyBytes, ROOT_KEY},
    partition_meta::{
        INVALID_KEY, INVALID_LEVEL, LEAF_LEVEL, Level, PartitionKey, PartitionState,
        PartitionStateDetails,
    },
    rot::{QueryVector, RandomOrthoTransformer, RotAlgorithm},
    search_set::{SearchResult, SearchSet},
    searcher::Searcher,
    store::{BoxFuture, PartitionMetadataToGet, PartitionToSearch, Store},
    store_error::{Error, Result},
    txn::{AddToPartitionsBatchOutcome, BatchRejectedPartition, Txn},
};

/// Helper struct for batch insert routing
struct RoutedPartitionBatch {
    // This is a best-effort hint for follow-up split scheduling. The same leaf
    // can be discovered through different parent paths while fixups are
    // reshaping the tree, so keep the first observed parent to preserve stable
    // routing order within the batch.
    parent_partition_key: PartitionKey,
    records: Vec<crate::txn::PartitionBatchRecord>,
}

fn push_routed_record(
    routed: &mut std::collections::BTreeMap<PartitionKey, RoutedPartitionBatch>,
    partition_key: PartitionKey,
    parent_partition_key: PartitionKey,
    record: crate::txn::PartitionBatchRecord,
) {
    let entry = routed
        .entry(partition_key)
        .or_insert_with(|| RoutedPartitionBatch {
            parent_partition_key,
            records: Vec::new(),
        });
    entry.records.push(record);
}

/// Options that control how the tree search proceeds.
#[derive(Debug, Clone)]
pub struct SearchOptions {
    /// BaseBeamSize is the default number of child partitions that will be
    /// searched at each level during insert, delete, and search operations.
    pub base_beam_size: usize,
    /// Controls whether searches may enqueue background fixups.
    pub allow_fixups: bool,
}

impl Default for SearchOptions {
    fn default() -> Self {
        Self {
            base_beam_size: IndexOptions::DEFAULT_BASE_BEAM_SIZE,
            allow_fixups: true,
        }
    }
}

impl SearchOptions {
    /// Creates search options with a custom base beam size.
    pub fn new(base_beam_size: usize) -> Self {
        Self {
            base_beam_size,
            allow_fixups: true,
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
    pub fn new(txn: &'a mut dyn Txn, distance_metric: DistanceMetric, level: Level) -> Self {
        Self {
            txn,
            query: QueryVector::default(),
            distance_metric,
            level,
            for_insert: false,
            for_delete: false,
            options: SearchOptions::default(),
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
    /// Random orthogonal transformation (ROT) applied before indexing/search.
    ///
    /// See [`RotAlgorithm`] for details.
    pub rot_algorithm: RotAlgorithm,

    /// Minimum partition size; partitions below this may be merged.
    pub min_partition_size: usize,

    /// Maximum partition size; partitions above this may be split.
    pub max_partition_size: usize,

    /// Default number of child partitions searched at each level.
    ///
    /// TODO: Adaptive search may tune this dynamically.
    pub base_beam_size: usize,

    /// Enables deterministic mode for routing/fixup randomness.
    ///
    /// When set, the index uses a deterministic RNG. As long as the index is
    /// initialized with the same seed and fixups run serially, the index
    /// behaves deterministically (useful for tests).
    pub is_deterministic: bool,

    /// Maximum number of background workers that can process fixups.
    pub max_workers: usize,

    /// Maximum number of pending fixups (queued or in-progress).
    pub max_fixups: usize,

    /// Time threshold after which a stalled split/merge step may be assisted by
    /// another worker.
    pub stalled_op_timeout: Duration,

    /// Max retry attempts for [`Index::insert`] and
    /// [`Index::search_for_insert`].
    pub max_insert_attempts: usize,

    /// Max retry attempts for [`Index::delete`] and
    /// [`Index::search_for_delete`].
    pub max_delete_attempts: usize,
}

impl IndexOptions {
    /// Default value for [`IndexOptions::min_partition_size`] when unset (`0`).
    pub const DEFAULT_MIN_PARTITION_SIZE: usize = 16;
    /// Default value for [`IndexOptions::max_partition_size`] when unset (`0`).
    pub const DEFAULT_MAX_PARTITION_SIZE: usize = 128;
    /// Default value for [`IndexOptions::base_beam_size`] when unset (`0`).
    pub const DEFAULT_BASE_BEAM_SIZE: usize = 8;
    /// Default value for [`IndexOptions::stalled_op_timeout`] used by fixup
    /// stalling checks. Do not change it to a too small value, fixups may
    /// likely be aborted before they are finished.
    pub const DEFAULT_STALLED_OP_TIMEOUT_MS: u64 = 500;
    pub const DEFAULT_STALLED_OP_TIMEOUT: Duration =
        Duration::from_millis(Self::DEFAULT_STALLED_OP_TIMEOUT_MS);
    /// Default value for [`IndexOptions::max_insert_attempts`] when unset
    /// (`0`).
    pub const DEFAULT_MAX_INSERT_ATTEMPTS: usize = 32;
    /// Default value for [`IndexOptions::max_delete_attempts`] when unset
    /// (`0`).
    pub const DEFAULT_MAX_DELETE_ATTEMPTS: usize = 2;

    #[cfg(test)]
    pub fn new_deterministic(is_deterministic: bool, max_workers: usize) -> Self {
        Self {
            rot_algorithm: RotAlgorithm::None,
            min_partition_size: Self::DEFAULT_MIN_PARTITION_SIZE,
            max_partition_size: Self::DEFAULT_MAX_PARTITION_SIZE,
            base_beam_size: Self::DEFAULT_BASE_BEAM_SIZE,
            is_deterministic,
            max_workers,
            max_fixups: DEFAULT_MAX_FIXUPS,
            stalled_op_timeout: Self::DEFAULT_STALLED_OP_TIMEOUT,
            max_insert_attempts: Self::DEFAULT_MAX_INSERT_ATTEMPTS,
            max_delete_attempts: Self::DEFAULT_MAX_DELETE_ATTEMPTS,
        }
    }

    fn fill_zero_defaults(&mut self) {
        if self.min_partition_size == 0 {
            self.min_partition_size = Self::DEFAULT_MIN_PARTITION_SIZE;
        }
        if self.max_partition_size == 0 {
            self.max_partition_size = Self::DEFAULT_MAX_PARTITION_SIZE;
        }
        if self.base_beam_size == 0 {
            self.base_beam_size = Self::DEFAULT_BASE_BEAM_SIZE;
        }
        if self.max_insert_attempts == 0 {
            self.max_insert_attempts = Self::DEFAULT_MAX_INSERT_ATTEMPTS;
        }
        if self.max_delete_attempts == 0 {
            self.max_delete_attempts = Self::DEFAULT_MAX_DELETE_ATTEMPTS;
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
/// the centroid (mean centroid in storage/ROT space) and tracks the partition's
/// current state.
///
/// - Leaf partitions reference base-table rows via [`ChildKey::VectorKey`] and
///   store quantized leaf payloads in storage/ROT space (currently RaBitQ7).
///   Leaf search distances are approximate; callers that need exact top-k must
///   rerank by fetching original vectors from the base table.
/// - Interior partitions reference child partitions via
///   [`ChildKey::PartitionKey`] and store routing centroids as raw `f32` bytes.
///   For spherical metrics (Cosine/InnerProduct), routing centroids are stored
///   as unit vectors.
///
/// The index supports multiple distance metrics: L2Squared, Cosine, and
/// InnerProduct. Normalization behavior varies by metric:
///
///   - Cosine: vectors are unit-normalized in storage/ROT space; routing
///     centroids are stored as unit vectors.
///   - InnerProduct: routing centroids are stored as unit vectors (spherical
///     centroids) to avoid magnitude skew during routing.
///   - L2Squared: no normalization is applied.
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
    /// Concrete TiKV-backed store used by this index instance.
    ///
    /// This is used for base-table row lookups when exact vectors are required
    /// by background maintenance code (e.g. split/merge fixups for quantized
    /// leaf partitions).
    pub(crate) kv_store: Arc<KvStore>,
    dims: usize,
    distance_metric: DistanceMetric,
    rot: RandomOrthoTransformer,
    pub(crate) table_row_key_prefix: Vec<u8>,
    pub(crate) vector_column_id: i64,

    shutdown: CancellationToken,
    fixup_close_tx: watch::Sender<()>,
    fixup_close_rx: watch::Receiver<()>,
    fixups: Arc<FixupProcessor>,
    fixup_workers_started: AtomicBool,
}

impl Drop for Index {
    fn drop(&mut self) {
        self.shutdown.cancel();
        let _ = self.fixup_close_tx.send(());
    }
}

struct InsertUpdater {
    child_key: ChildKey,
}

impl<'txn> UpdateFn<'txn> for InsertUpdater {
    fn call<'b>(
        &'b mut self,
        ctx: &'b mut Context<'txn>,
        result: SearchResult,
    ) -> BoxFuture<'b, Result<SearchResult>> {
        let child_key = self.child_key.clone();
        Box::pin(async move {
            let partition_key = result.child_key.to_partition_key()?;
            let level = ctx.level - 1;
            let query_vector = ctx.query.transformed();

            #[cfg(debug_assertions)]
            {
                // In debug builds, sanity-check unit vectors (ROT preserves norm).
                if ctx.distance_metric == DistanceMetric::Cosine
                    || (ctx.distance_metric == DistanceMetric::InnerProduct && level != LEAF_LEVEL)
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
            let (_level, state_details) = ctx
                .txn
                .get_partition_state_details(partition_key, true /* for_update */)
                .await?;
            if state_details.state.can_skip_remove() {
                // The partition will be cleared or deleted anyway, so no need to
                // remove from it. Go to the next candidate.
                return Err(Error::ConditionFailed(
                    crate::store_error::ConditionFailedReason::PartitionStateDisallows {
                        operation: "removing vectors",
                        state: state_details.state,
                    },
                ));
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
            let partition_key = result.child_key.to_partition_key()?;
            let metadata = ctx
                .txn
                .get_partition_metadata(partition_key, true /* for_update */)
                .await?;
            if !metadata.state_details.state.allow_add() {
                return Err(Error::ConditionFailed(
                    crate::store_error::ConditionFailedReason::PartitionStateDisallows {
                        operation: "adding vectors",
                        state: metadata.state_details.state,
                    },
                ));
            }
            result.vector = Some(metadata.centroid);
            Ok(result)
        })
    }
}

/// Updater used by [`Index::batch_insert`] during its routing phase.
///
/// This avoids acquiring metadata locks while determining the target leaf
/// partition for each record. The write phase then locks all touched partition
/// metadata keys (for update) in a deterministic order to prevent deadlocks
/// between concurrent batch inserts.
fn ensure_partition_allows_add(state: PartitionState) -> Result<()> {
    if state.allow_add() {
        return Ok(());
    }
    Err(Error::ConditionFailed(
        crate::store_error::ConditionFailedReason::PartitionStateDisallows {
            operation: "adding vectors",
            state,
        },
    ))
}

struct BatchInsertRouteUpdater {
    // `None` means the root metadata was missing during the routing phase of
    // an empty index. The write phase will create the root when it fetches the
    // metadata key for update.
    state_by_partition: HashMap<PartitionKey, Option<PartitionState>>,
}

impl BatchInsertRouteUpdater {
    fn new() -> Self {
        Self {
            state_by_partition: HashMap::new(),
        }
    }
}

impl<'txn> UpdateFn<'txn> for BatchInsertRouteUpdater {
    fn call<'b>(
        &'b mut self,
        ctx: &'b mut Context<'txn>,
        result: SearchResult,
    ) -> BoxFuture<'b, Result<SearchResult>> {
        Box::pin(async move {
            let partition_key = result.child_key.to_partition_key()?;

            let state = match self.state_by_partition.get(&partition_key).copied() {
                Some(state) => state,
                None => {
                    let state = match ctx
                        .txn
                        .get_partition_state_details(partition_key, false /* for_update */)
                        .await
                    {
                        Ok((_level, state_details)) => Some(state_details.state),
                        // When inserting into an empty index, the root partition metadata may not
                        // yet exist. The transactional layer can create it when it is fetched for
                        // update during the write phase.
                        Err(Error::PartitionNotFound(pk))
                            if pk == ROOT_KEY && partition_key == ROOT_KEY =>
                        {
                            None
                        }
                        Err(e) => return Err(e),
                    };
                    self.state_by_partition.insert(partition_key, state);
                    state
                }
            };

            if let Some(state) = state {
                ensure_partition_allows_add(state)?;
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
            let (_level, state_details) = ctx
                .txn
                .get_partition_state_details(partition_key, true /* for_update */)
                .await?;
            if state_details.state.can_skip_remove() {
                // The partition will be cleared or deleted anyway, so no need to
                // remove from it. Go to the next candidate.
                return Err(Error::ConditionFailed(
                    crate::store_error::ConditionFailedReason::PartitionStateDisallows {
                        operation: "removing vectors",
                        state: state_details.state,
                    },
                ));
            }
            Ok(result)
        })
    }
}

impl Index {
    /// Creates a new index instance backed by the provided [`Store`].
    pub async fn new(
        kv_store: Arc<KvStore>,
        dims: usize,
        distance_metric: DistanceMetric,
        seed: u64,
        mut options: IndexOptions,
        vector_column_id: i64,
    ) -> anyhow::Result<Arc<Self>> {
        if dims == 0 {
            return Err(anyhow::anyhow!("dims must be > 0, got: {}", dims));
        }

        let store: Arc<dyn Store> = kv_store.clone();
        let index_key = kv_store.index_key();
        let table_row_key_prefix = crate::tikv_row_vector::encode_table_row_key_prefix(
            index_key.keyspace_id,
            index_key.table_id,
        );

        options.fill_zero_defaults();
        if options.max_partition_size < 2 {
            return Err(anyhow::anyhow!("max_partition_size cannot be less than 2"));
        }
        if options.min_partition_size > options.max_partition_size {
            return Err(anyhow::anyhow!(
                "min_partition_size cannot exceed max_partition_size: {} > {}",
                options.min_partition_size,
                options.max_partition_size
            ));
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
        if options.max_fixups == 0 {
            options.max_fixups = DEFAULT_MAX_FIXUPS;
        }

        info!("creating index with options: {:?}", options);
        let is_deterministic = options.is_deterministic;
        let max_fixups = options.max_fixups;
        let index = Arc::new_cyclic(|weak| Index {
            options,
            store,
            kv_store: kv_store.clone(),
            dims,
            distance_metric,
            rot,
            table_row_key_prefix,
            vector_column_id,
            shutdown: shutdown.clone(),
            fixup_close_tx,
            fixup_close_rx,
            fixups: Arc::new(FixupProcessor::new(
                shutdown.clone(),
                weak.clone(),
                fixup_seed,
                is_deterministic,
                max_fixups,
            )),
            fixup_workers_started: AtomicBool::new(false),
        });

        Ok(index)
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

    #[cfg(test)]
    pub fn fixups_arc(&self) -> Arc<FixupProcessor> {
        self.fixups.clone()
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
    pub(crate) fn transform_vector(
        &self,
        original: VectorRef<'_>,
        randomized: &mut [f32],
    ) -> Result<()> {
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

    /// Shuts down background fixup workers for this index instance.
    ///
    /// This is idempotent and is also invoked when the final `Arc<Index>` is
    /// dropped.
    pub fn close(&self) {
        self.shutdown.cancel();
        let _ = self.fixup_close_tx.send(());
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
        let start = Instant::now();
        let res: Result<()> = async {
            self.validate_query_dims(vec)?;
            self.start_fixup_workers().await;
            self.setup_insert_context(ctx, LEAF_LEVEL);
            ctx.query
                .init_for_insert(self.distance_metric, vec, &self.rot);

            let child_key = ChildKey::VectorKey(key);
            let result = self.insert_helper(ctx, child_key).await?;

            // Do an inconsistent scan of the partition to see if it might be ready to
            // split. This is necessary because the search does not scan leaf partitions.
            // Unless we do this, we may never realize the partition is oversized.
            //
            // NOTE: The scan is not performed in the scope of the current transaction,
            // so it will not reflect the effects of this operation. That's OK, since it's
            // not necessary to split at exactly the point where the partition becomes
            // oversized.
            if ctx.options.allow_fixups {
                if let ChildKey::PartitionKey(partition_key) = &result.child_key {
                    let count = self
                        .store
                        .estimate_partition_count(*partition_key, self.options.max_partition_size)
                        .await?;
                    // The estimate is read outside the scope of the current transaction, so it may
                    // not reflect the insert that just happened. Project the post-commit size.
                    let projected_count = count.saturating_add(1);
                    self.try_add_split(
                        ctx.txn,
                        result.parent_partition_key,
                        *partition_key,
                        projected_count,
                        false, // single_step
                    )
                    .await?;
                }
            }

            Ok(())
        }
        .await;

        crate::metrics::SPFRESH_INDEX_OP_DURATION_SECONDS
            .with_label_values(&["insert"])
            .observe(start.elapsed().as_secs_f64());
        crate::metrics::SPFRESH_INDEX_OP_TOTAL
            .with_label_values(&["insert", crate::metrics::op_result_label(&res)])
            .inc();
        res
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
        let start = Instant::now();
        let mut record_count: u64 = 0;
        let res: Result<()> = async {
            use std::collections::BTreeMap;

            self.start_fixup_workers().await;
            self.setup_insert_context(ctx, LEAF_LEVEL);
            ctx.txn.enable_txn_partition_cache();

            // Route all records first without acquiring metadata locks. This keeps lock
            // hold time short and lets the write phase lock *all* touched partition
            // metadata keys up-front (in a deterministic order), preventing TiKV
            // pessimistic deadlocks between concurrent batch inserts.
            //
            // Map: leaf_partition_key -> (parent_partition_key, encoded_records)
            //
            // We store already-encoded vector values so we can avoid re-running ROT
            // + normalization a second time during the write phase.
            let mut routed: BTreeMap<PartitionKey, RoutedPartitionBatch> = BTreeMap::new();
            // Keep the exact transformed vectors around for reroute. When a
            // batch insert write attempt races with split/merge state
            // transitions, we must reroute records through fresh searches or
            // split-target centroids. Reusing the already transformed vectors
            // avoids re-running ROT + normalization on rejected records while
            // still preserving exact routing behavior.
            {
                let _route_timer =
                    crate::metrics::SPFRESH_BATCH_INSERT_ROUTE_DURATION_SECONDS.start_timer();
                let mut route_updater = BatchInsertRouteUpdater::new();

                for (vec, key) in records {
                    record_count += 1;
                    self.validate_query_dims(vec.as_ref())?;
                    ctx.query
                        .init_for_insert(self.distance_metric, vec.as_ref(), &self.rot);

                    let result = self
                        .search_for_update_helper(
                            ctx,
                            &mut route_updater,
                            None,
                            self.options.max_insert_attempts,
                        )
                        .await?
                        .ok_or_else(|| {
                            Error::Other(Box::new(std::io::Error::new(
                                std::io::ErrorKind::Other,
                                "insert failed to find a partition",
                            )))
                        })?;
                    let partition_key = result.child_key.to_partition_key()?;
                    let value =
                        crate::quantize::rabitq::encode_leaf_value_rabitq(ctx.query.transformed());
                    let child_key = ChildKey::VectorKey(key);
                    let record = crate::txn::PartitionBatchRecord {
                        child_key,
                        encoded_vector_value: value,
                        transformed_vector: crate::Vector::copy_from_f32(
                            ctx.query.transformed().data(),
                        ),
                    };
                    push_routed_record(
                        &mut routed,
                        partition_key,
                        result.parent_partition_key,
                        record,
                    );
                }
            }

            let _write_timer =
                crate::metrics::SPFRESH_BATCH_INSERT_WRITE_DURATION_SECONDS.start_timer();
            let level = ctx.level.saturating_sub(1);
            // The write phase can race with split/merge state transitions even if the
            // routing phase succeeded. Ensure we can always perform at least one
            // reroute attempt after the first write attempt.
            let mut remaining_attempts = self.options.max_insert_attempts.max(2);

            loop {
                // Keep ordering stable so fixup scheduling is deterministic (important for
                // tests and for predictable partition-key allocation).
                let mut batches = Vec::with_capacity(routed.len());
                let mut touched = Vec::with_capacity(routed.len());
                for (partition_key, batch) in routed.iter_mut() {
                    if batch.records.is_empty() {
                        continue;
                    }
                    touched.push((
                        *partition_key,
                        batch.parent_partition_key,
                        batch.records.len(),
                    ));
                    batches.push((*partition_key, std::mem::take(&mut batch.records)));
                }

                match ctx.txn.add_to_partitions_batch(level, batches).await? {
                    AddToPartitionsBatchOutcome::Applied(committed_count_hints) => {
                        debug_assert_eq!(
                            committed_count_hints.len(),
                            touched.len(),
                            "batch insert should return one count hint per touched partition"
                        );

                        for (
                            (partition_key, parent_partition_key, inserted),
                            (hint_key, committed_hint),
                        ) in touched
                            .into_iter()
                            .zip(committed_count_hints.iter().copied())
                        {
                            debug_assert_eq!(
                                partition_key, hint_key,
                                "count hints should be returned in partition-key order"
                            );

                            let projected = (committed_hint as usize).saturating_add(inserted);
                            self.try_add_split(
                                ctx.txn,
                                parent_partition_key,
                                partition_key,
                                projected,
                                false, // single_step
                            )
                            .await?;
                        }
                        break;
                    }
                    AddToPartitionsBatchOutcome::Retry {
                        partitions,
                        rejected,
                    } => {
                        remaining_attempts = remaining_attempts.saturating_sub(1);
                        if remaining_attempts == 0 {
                            return Err(Error::ConditionFailed(
                                crate::store_error::ConditionFailedReason::Other(
                                    "batch insert failed to reroute rejected partitions",
                                ),
                            ));
                        }
                        crate::metrics::SPFRESH_BATCH_INSERT_RETRY_TOTAL.inc();

                        // Restore drained record batches back into the routing map.
                        for (partition_key, records) in partitions {
                            let batch = routed.get_mut(&partition_key).ok_or_else(|| {
                                Error::Other(Box::new(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    format!(
                                        "batch insert retry returned unexpected partition key {}",
                                        partition_key
                                    ),
                                )))
                            })?;
                            debug_assert!(
                                batch.records.is_empty(),
                                "expected drained record batch for partition {}",
                                partition_key
                            );
                            batch.records = records;
                        }

                        // Reroute rejected partitions
                        let mut reroute_updater = BatchInsertRouteUpdater::new();
                        for BatchRejectedPartition {
                            partition_key,
                            state_details,
                        } in rejected
                        {
                            let Some(batch) = routed.remove(&partition_key) else {
                                continue;
                            };
                            if batch.records.is_empty() {
                                continue;
                            }

                            let parent_partition_key = batch.parent_partition_key;
                            let records = batch.records;

                            // Try to reroute using split targets if available
                            match self
                                .reroute_to_split_targets(
                                    ctx,
                                    &mut routed,
                                    parent_partition_key,
                                    partition_key,
                                    records,
                                    state_details.as_ref(),
                                )
                                .await?
                            {
                                None => {
                                    // Successfully rerouted
                                }
                                Some(records) => {
                                    // Fall back to rerouting each record via a fresh search
                                    self.reroute_via_search(
                                        ctx,
                                        &mut routed,
                                        &mut reroute_updater,
                                        records,
                                    )
                                    .await?;
                                }
                            }
                        }
                    }
                }
            }

            Ok(())
        }
        .await;

        let result_label = crate::metrics::op_result_label(&res);
        crate::metrics::SPFRESH_INDEX_OP_DURATION_SECONDS
            .with_label_values(&["batch_insert"])
            .observe(start.elapsed().as_secs_f64());
        crate::metrics::SPFRESH_INDEX_OP_TOTAL
            .with_label_values(&["batch_insert", result_label])
            .inc();
        crate::metrics::SPFRESH_BATCH_INSERT_RECORDS_TOTAL
            .with_label_values(&[result_label])
            .inc_by(record_count);
        res
    }

    /// Reroute records to split targets if the partition is draining for split.
    /// Returns Ok(None) if successfully rerouted, Ok(Some(records)) if fallback
    /// is needed.
    async fn reroute_to_split_targets(
        &self,
        ctx: &mut Context<'_>,
        routed: &mut std::collections::BTreeMap<PartitionKey, RoutedPartitionBatch>,
        parent_partition_key: PartitionKey,
        source_partition_key: PartitionKey,
        records: Vec<crate::txn::PartitionBatchRecord>,
        state_details: Option<&PartitionStateDetails>,
    ) -> Result<Option<Vec<crate::txn::PartitionBatchRecord>>> {
        let Some(state_details) = state_details else {
            return Ok(Some(records));
        };

        if state_details.state != PartitionState::DrainingForSplit {
            return Ok(Some(records));
        }

        let mut targets = self
            .load_split_target_centroids(ctx, source_partition_key, state_details)
            .await?;
        let Some((target2, c2)) = targets.pop() else {
            return Ok(Some(records));
        };
        let Some((target1, c1)) = targets.pop() else {
            return Ok(Some(records));
        };
        if !targets.is_empty() {
            return Ok(Some(records));
        }

        let record_count = records.len() as u64;
        let c1 = c1.as_ref();
        let c2 = c2.as_ref();

        match ctx.distance_metric {
            DistanceMetric::L2Squared => {
                for record in records {
                    let query = record.transformed_vector.as_ref();
                    let d1 = crate::vector::l2_squared(query, c1);
                    let d2 = crate::vector::l2_squared(query, c2);
                    let target = if d1 <= d2 { target1 } else { target2 };

                    push_routed_record(routed, target, parent_partition_key, record);
                }
            }
            DistanceMetric::InnerProduct | DistanceMetric::Cosine => {
                let inv_centroid_norm1 = crate::vector::inv_norm_or_one(c1);
                let inv_centroid_norm2 = crate::vector::inv_norm_or_one(c2);

                for record in records {
                    let query = record.transformed_vector.as_ref();
                    let d1 = crate::vector::normalized_negative_dot(query, c1, inv_centroid_norm1);
                    let d2 = crate::vector::normalized_negative_dot(query, c2, inv_centroid_norm2);
                    let target = if d1 <= d2 { target1 } else { target2 };

                    push_routed_record(routed, target, parent_partition_key, record);
                }
            }
        }
        crate::metrics::SPFRESH_BATCH_INSERT_REROUTE_RECORDS_TOTAL
            .with_label_values(&["split_targets"])
            .inc_by(record_count);
        Ok(None)
    }

    /// Reroute records via fresh search
    async fn reroute_via_search(
        &self,
        ctx: &mut Context<'_>,
        routed: &mut std::collections::BTreeMap<PartitionKey, RoutedPartitionBatch>,
        reroute_updater: &mut BatchInsertRouteUpdater,
        records: Vec<crate::txn::PartitionBatchRecord>,
    ) -> Result<()> {
        let record_count = records.len() as u64;
        for record in records {
            ctx.query
                .init_transformed(record.transformed_vector.as_ref());

            let result = self
                .search_for_update_helper(
                    ctx,
                    reroute_updater,
                    None,
                    self.options.max_insert_attempts,
                )
                .await?
                .ok_or_else(|| {
                    Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        "insert failed to find a partition",
                    )))
                })?;

            let new_partition_key = result.child_key.to_partition_key()?;
            push_routed_record(
                routed,
                new_partition_key,
                result.parent_partition_key,
                record,
            );
        }
        crate::metrics::SPFRESH_BATCH_INSERT_REROUTE_RECORDS_TOTAL
            .with_label_values(&["search"])
            .inc_by(record_count);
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
        let mut updater = InsertUpdater { child_key };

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
        let start = Instant::now();
        let res: Result<bool> = async {
            self.validate_query_dims(vec)?;
            self.start_fixup_workers().await;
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
        .await;

        crate::metrics::SPFRESH_INDEX_OP_DURATION_SECONDS
            .with_label_values(&["delete"])
            .observe(start.elapsed().as_secs_f64());
        crate::metrics::SPFRESH_INDEX_OP_TOTAL
            .with_label_values(&["delete", crate::metrics::delete_result_label(&res)])
            .inc();
        res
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
        let start = Instant::now();
        let res: Result<()> = async {
            self.validate_query_dims(vec)?;
            if options.allow_fixups {
                self.start_fixup_workers().await;
            }
            self.setup_context(ctx, LEAF_LEVEL, options);
            // Search operates in storage/ROT space. When callers need original
            // row vectors (for exact distances / projection), they should fetch
            // them from TiKV using the row key/handle instead of relying on
            // quantized leaf payload reconstruction.
            ctx.query
                .init_for_insert(self.distance_metric, vec, &self.rot);
            self.search_helper(ctx, search_set).await
        }
        .await;

        crate::metrics::SPFRESH_INDEX_OP_DURATION_SECONDS
            .with_label_values(&["search"])
            .observe(start.elapsed().as_secs_f64());
        crate::metrics::SPFRESH_INDEX_OP_TOTAL
            .with_label_values(&["search", crate::metrics::op_result_label(&res)])
            .inc();
        res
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
        let start = Instant::now();
        let res: Result<SearchResult> = async {
            self.validate_query_dims(vec)?;
            self.start_fixup_workers().await;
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

            // Do an inconsistent scan of the partition to see if it might be ready to
            // split. This is necessary because the search does not scan leaf partitions.
            // Unless we do this, we may never realize the partition is oversized.
            //
            // NOTE: The scan is not performed in the scope of the current transaction,
            // so it will not reflect the effects of this operation. That's OK, since it's
            // not necessary to split at exactly the point where the partition becomes
            // oversized.
            if ctx.options.allow_fixups {
                if let ChildKey::PartitionKey(partition_key) = &result.child_key {
                    let count = self
                        .store
                        .estimate_partition_count(*partition_key, self.options.max_partition_size)
                        .await?;
                    // `search_for_insert` does not perform the KV write, so the store-level
                    // estimate reflects only committed state. Project the
                    // post-insert size.
                    let projected_count = count.saturating_add(1);
                    self.try_add_split(
                        ctx.txn,
                        result.parent_partition_key,
                        *partition_key,
                        projected_count,
                        false, // single_step
                    )
                    .await?;
                }
            }

            Ok(result)
        }
        .await;

        crate::metrics::SPFRESH_INDEX_OP_DURATION_SECONDS
            .with_label_values(&["search_for_insert"])
            .observe(start.elapsed().as_secs_f64());
        crate::metrics::SPFRESH_INDEX_OP_TOTAL
            .with_label_values(&["search_for_insert", crate::metrics::op_result_label(&res)])
            .inc();
        res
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
        let start = Instant::now();
        let res: Result<Option<SearchResult>> = async {
            self.validate_query_dims(vec)?;
            self.start_fixup_workers().await;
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
        .await;

        crate::metrics::SPFRESH_INDEX_OP_DURATION_SECONDS
            .with_label_values(&["search_for_delete"])
            .observe(start.elapsed().as_secs_f64());
        crate::metrics::SPFRESH_INDEX_OP_TOTAL
            .with_label_values(&[
                "search_for_delete",
                crate::metrics::option_result_label(&res),
            ])
            .inc();
        res
    }

    /// discard_fixups drops all pending fixups. It is used for testing.
    pub async fn discard_fixups(&self) {
        self.fixups.discard().await;
    }

    /// process_fixups waits until all pending fixups have been processed by
    /// background workers.
    pub async fn process_fixups(&self) {
        self.start_fixup_workers().await;
        self.fixups.process(self.fixup_close_rx.clone()).await;
    }

    /// pending_fixup_count returns the number of fixups currently pending
    /// (queued or in-progress). This is a non-blocking method suitable for
    /// quick checks during bulk loading.
    pub fn pending_fixup_count(&self) -> usize {
        self.fixups.pending_count()
    }

    /// Waits until the pending fixup count drops to `threshold` or below.
    pub async fn wait_pending_fixups_at_most(&self, threshold: usize) {
        self.fixups
            .wait_pending_count_at_most(threshold, self.fixup_close_rx.clone())
            .await;
    }

    /// split_fixup_success_count returns the number of successful split fixups
    /// completed by this index instance.
    ///
    /// This is a non-blocking method suitable for tests and lightweight
    /// observability.
    pub fn split_fixup_success_count(&self) -> u64 {
        self.fixups.split_fixup_success_count()
    }

    /// Starts background fixup workers for this index instance.
    ///
    /// This is idempotent and is safe to call on hot paths. Read-only callers
    /// that set `SearchOptions.allow_fixups=false` can skip calling this to
    /// avoid spawning any background tasks.
    pub async fn start_fixup_workers(&self) {
        if self.fixup_workers_started.load(Ordering::Acquire) {
            return;
        }
        self.fixups
            .start_workers(self.options.max_workers, self.fixup_close_rx.clone())
            .await;
        self.fixup_workers_started.store(true, Ordering::Release);
    }

    /// add_split enqueues a split fixup.
    pub async fn add_split(
        &self,
        parent_partition_key: u64,
        partition_key: u64,
        single_step: bool,
    ) {
        self.fixups
            .add_split(parent_partition_key, partition_key, single_step)
            .await;
    }

    /// add_merge enqueues a merge fixup.
    pub async fn add_merge(
        &self,
        parent_partition_key: u64,
        partition_key: u64,
        single_step: bool,
    ) {
        self.fixups
            .add_merge(parent_partition_key, partition_key, single_step)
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
    fn setup_context(&self, ctx: &mut Context<'_>, level: Level, options: SearchOptions) {
        ctx.distance_metric = self.distance_metric;
        ctx.level = level;
        ctx.for_insert = false;
        ctx.for_delete = false;
        ctx.options = options;
        if ctx.options.base_beam_size == 0 {
            ctx.options.base_beam_size = self.options.base_beam_size;
        }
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

    /// Returns true if a split fixup should be enqueued.
    ///
    /// We only enqueue size-based splits for `Ready` partitions. Partitions in
    /// other states (e.g. `Updating` split targets) cannot be split and would
    /// cause redundant fixups and noisy logs.
    ///
    /// For in-progress split states we still allow fixups when the split might
    /// be stalled so another worker can assist.
    pub(crate) fn should_enqueue_split_fixup(
        &self,
        state_details: &PartitionStateDetails,
        count: usize,
    ) -> bool {
        let oversize = count > self.options.max_partition_size;
        (oversize && state_details.state == PartitionState::Ready)
            || state_details.maybe_split_stalled(self.options.stalled_op_timeout)
    }

    async fn try_add_split(
        &self,
        txn: &mut dyn Txn,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
        count: usize,
        single_step: bool,
    ) -> Result<()> {
        if count <= self.options.max_partition_size {
            return Ok(());
        }
        let (_level, state_details) = txn
            .get_partition_state_details(partition_key, false /* for_update */)
            .await?;
        if self.should_enqueue_split_fixup(&state_details, count) {
            self.add_split(parent_partition_key, partition_key, single_step)
                .await;
            return Ok(());
        }

        if state_details.state == PartitionState::Updating && state_details.source != INVALID_KEY {
            let source_parent_partition_key = if state_details.source == ROOT_KEY {
                INVALID_KEY
            } else {
                parent_partition_key
            };
            self.add_split(
                source_parent_partition_key,
                state_details.source,
                single_step,
            )
            .await;
            return Ok(());
        }

        Ok(())
    }

    /// Returns true if a merge fixup should be enqueued.
    ///
    /// Size-based merges are only started for non-root `Ready` partitions when
    /// the current search batch proves there is at least one sibling at the
    /// same level. In-progress merges may still be re-enqueued once they look
    /// stalled so another worker can continue them.
    pub(crate) fn should_enqueue_merge_fixup(
        &self,
        partition_key: PartitionKey,
        state_details: &PartitionStateDetails,
        count: usize,
        sibling_count: usize,
    ) -> bool {
        let undersized_ready = partition_key != ROOT_KEY
            && sibling_count > 1
            && count < self.options.min_partition_size
            && state_details.state == PartitionState::Ready;
        undersized_ready || state_details.maybe_merge_stalled(self.options.stalled_op_timeout)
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
        // `searcher.next` needs `&mut Context` and `&mut SearchSet` at the same
        // time. Keep the search scratch out of `ctx` during this helper to avoid
        // borrow checker gymnastics in the hot loop.
        let mut temp_search_set = std::mem::take(&mut ctx.temp_search_set);
        let res: Result<Option<SearchResult>> = async {
            temp_search_set.clear();
            // Update operations only need keys and distances. Avoid carrying vectors
            // through the search pipeline (leaf vectors / interior centroids).
            temp_search_set.include_vectors = false;
            ctx.query.set_leaf_vectors_randomized(true);
            if ctx.for_insert {
                temp_search_set.max_results = 1;
                temp_search_set.match_key = None;
            } else {
                temp_search_set.max_results = 1;
                temp_search_set.match_key = delete_key.clone();
            }

            searcher.init();

            while remaining_attempts > 0 {
                let result = match temp_search_set.pop_best_result() {
                    Some(r) => r,
                    None => {
                        remaining_attempts -= 1;
                        let ok = searcher.next(self, ctx, &mut temp_search_set).await?;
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
                    Ok(result) => return Ok(Some(result)),
                    Err(e) => match e {
                        Error::ConditionFailed(_reason) => {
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
                                let (_level, state_details) = ctx
                                    .txn
                                    .get_partition_state_details(source_partition_key, false)
                                    .await?;
                                self.fallback_on_targets(
                                    ctx,
                                    &mut temp_search_set,
                                    parent_partition_key,
                                    source_partition_key,
                                    state_details,
                                )
                                .await?;
                            }
                        }
                        Error::PartitionNotFound(_) => continue,
                        other => return Err(other),
                    },
                }
            }

            if ctx.for_insert {
                return Err(Error::Other(Box::new(
                    crate::store_error::InsertRoutingError { level: ctx.level },
                )));
            }

            Ok(None)
        }
        .await;

        ctx.temp_search_set = temp_search_set;
        res
    }

    /// Computes distances for fallback candidates and adds them to
    /// `search_set`.
    ///
    /// `targets` must have `SearchResult::vector` populated with the centroid
    /// vectors used for routing. This helper computes `query_distance` in-place
    /// and then drops centroid vectors when `search_set` does not request them.
    fn add_fallback_targets(
        &self,
        ctx: &mut Context<'_>,
        search_set: &mut SearchSet,
        mut targets: Vec<SearchResult>,
    ) -> Result<()> {
        if targets.is_empty() {
            return Ok(());
        }

        ctx.query
            .compute_exact_distances(ctx.distance_metric, ctx.level, &mut targets)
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
        Ok(())
    }

    fn split_target_keys(
        state: &PartitionStateDetails,
        source_partition_key: PartitionKey,
    ) -> Vec<PartitionKey> {
        if state.target1 == INVALID_KEY || state.target2 == INVALID_KEY {
            return Vec::new();
        }

        let mut target_keys = Vec::with_capacity(2);
        for target in [state.target1, state.target2] {
            if target == source_partition_key || target_keys.contains(&target) {
                continue;
            }
            target_keys.push(target);
        }
        target_keys
    }

    async fn load_split_target_centroids(
        &self,
        ctx: &mut Context<'_>,
        source_partition_key: PartitionKey,
        state: &PartitionStateDetails,
    ) -> Result<Vec<(PartitionKey, Vector)>> {
        let target_keys = Self::split_target_keys(state, source_partition_key);
        if target_keys.is_empty() {
            return Ok(Vec::new());
        }

        let mut centroids = ctx.txn.get_partition_centroids(&target_keys, false).await?;
        let mut targets = Vec::with_capacity(target_keys.len());
        for target in target_keys {
            if let Some(centroid) = centroids.remove(&target) {
                targets.push((target, centroid));
            }
        }
        Ok(targets)
    }

    /// Adds fallback candidates when a routed leaf partition disallows inserts.
    ///
    /// This is called when a write attempt fails because the target partition
    /// is in a transient state that disallows adds (e.g. split
    /// draining/deleting, or merge `Merging`).
    ///
    /// - Split states: fall back to the two split targets recorded in
    ///   `state_details`.
    /// - `Merging`: fall back to the current siblings under the same parent
    ///   (excluding the source).
    async fn fallback_on_targets(
        &self,
        ctx: &mut Context<'_>,
        search_set: &mut SearchSet,
        parent_partition_key: u64,
        source_partition_key: u64,
        state: PartitionStateDetails,
    ) -> Result<()> {
        match state.state {
            PartitionState::DrainingForSplit | PartitionState::DeletingForSplit => {
                let split_targets = self
                    .load_split_target_centroids(ctx, source_partition_key, &state)
                    .await?;

                let mut targets = Vec::with_capacity(split_targets.len());
                for (target, centroid) in split_targets {
                    targets.push(SearchResult {
                        query_distance: 0.0,
                        error_bound: 0.0,
                        centroid_distance: 0.0,
                        parent_partition_key,
                        child_key: ChildKey::PartitionKey(target),
                        vector: Some(centroid),
                    });
                }

                self.add_fallback_targets(ctx, search_set, targets)?;
            }
            PartitionState::Merging => {
                if source_partition_key == ROOT_KEY {
                    return Ok(());
                }

                let mut sibling_keys = match self
                    .store
                    .try_get_partition_child_partition_keys(parent_partition_key)
                    .await
                {
                    Ok(keys) => keys,
                    Err(Error::PartitionNotFound(_)) => return Ok(()),
                    Err(e) => return Err(e),
                };
                sibling_keys.retain(|partition_key| *partition_key != source_partition_key);
                if sibling_keys.is_empty() {
                    return Ok(());
                }

                let mut to_get: Vec<_> = sibling_keys
                    .iter()
                    .copied()
                    .map(PartitionMetadataToGet::new)
                    .collect();
                self.store.try_get_partition_metadata(&mut to_get).await?;

                let mut targets = Vec::with_capacity(to_get.len());
                for mut sibling in to_get {
                    let sibling_key = sibling.key;
                    let metadata = sibling.take_metadata();
                    if !metadata.state_details.state.allow_add() {
                        continue;
                    }
                    targets.push(SearchResult {
                        query_distance: 0.0,
                        error_bound: 0.0,
                        centroid_distance: 0.0,
                        parent_partition_key,
                        child_key: ChildKey::PartitionKey(sibling_key),
                        vector: Some(metadata.centroid),
                    });
                }

                self.add_fallback_targets(ctx, search_set, targets)?;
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
        // Leaf vectors (when returned) are in storage/ROT space.
        ctx.query.set_leaf_vectors_randomized(true);
        searcher.init();

        let search_res = searcher.next(self, ctx, search_set).await;
        ctx.searcher = searcher;

        match search_res {
            Ok(true) => Ok(()),
            Ok(false) => Err(Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                "expected searcher.next to return true",
            )))),
            Err(err) => Err(err),
        }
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
                Err(Error::PartitionNotFound(_)) => {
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
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use async_trait::async_trait;
    use bytes::Bytes;
    use tikv_client::Key;
    use tokio::sync::{Barrier, oneshot};

    use super::*;
    use crate::{
        Vector,
        encoding::{PartitionMetaItem, encode_index_key_prefix, encode_partition_meta_item_key},
        fixup::processor::FixupType,
        kv_client_mock::MockKvTxnClient,
        kvstore::KvStore,
        partition::ROOT_KEY,
        partition_meta::{
            LEAF_LEVEL, PartitionMetadata, PartitionState, PartitionStateDetails, SECOND_LEVEL,
        },
        test_util::{
            drain_search_set, new_mock_store_arc, put_base_table_vector_row, search_set_with_limit,
        },
    };

    struct CountCentroidGetTxn<'a> {
        inner: &'a mut dyn Txn,
        centroid_gets: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Txn for CountCentroidGetTxn<'_> {
        fn enable_txn_partition_cache(&mut self) {
            self.inner.enable_txn_partition_cache();
        }

        async fn get_applied_base_ts(
            &mut self,
        ) -> crate::store_error::Result<Option<crate::txn::AppliedBaseTs>> {
            self.inner.get_applied_base_ts().await
        }

        async fn put_applied_base_ts(
            &mut self,
            applied_base_ts: crate::txn::AppliedBaseTs,
        ) -> crate::store_error::Result<()> {
            self.inner.put_applied_base_ts(applied_base_ts).await
        }

        async fn get_index_state(
            &mut self,
        ) -> crate::store_error::Result<Option<crate::txn::IndexState>> {
            self.inner.get_index_state().await
        }

        async fn put_index_state(
            &mut self,
            index_state: crate::txn::IndexState,
        ) -> crate::store_error::Result<()> {
            self.inner.put_index_state(index_state).await
        }

        async fn get_incremental_owner_lease(
            &mut self,
        ) -> crate::store_error::Result<Option<crate::txn::IncrementalOwnerLease>> {
            self.inner.get_incremental_owner_lease().await
        }

        async fn put_incremental_owner_lease(
            &mut self,
            incremental_owner_lease: crate::txn::IncrementalOwnerLease,
        ) -> crate::store_error::Result<()> {
            self.inner
                .put_incremental_owner_lease(incremental_owner_lease)
                .await
        }

        async fn get_partition_metadata(
            &mut self,
            partition_key: PartitionKey,
            for_update: bool,
        ) -> crate::store_error::Result<PartitionMetadata> {
            self.inner
                .get_partition_metadata(partition_key, for_update)
                .await
        }

        async fn get_partition_state_details(
            &mut self,
            partition_key: PartitionKey,
            for_update: bool,
        ) -> crate::store_error::Result<(Level, PartitionStateDetails)> {
            self.inner
                .get_partition_state_details(partition_key, for_update)
                .await
        }

        async fn get_partition_centroid(
            &mut self,
            partition_key: PartitionKey,
            for_update: bool,
        ) -> crate::store_error::Result<Vector> {
            self.centroid_gets.fetch_add(1, Ordering::Relaxed);
            self.inner
                .get_partition_centroid(partition_key, for_update)
                .await
        }

        async fn get_partition_centroids(
            &mut self,
            partition_keys: &[PartitionKey],
            for_update: bool,
        ) -> crate::store_error::Result<std::collections::HashMap<PartitionKey, Vector>> {
            self.inner
                .get_partition_centroids(partition_keys, for_update)
                .await
        }

        async fn add_to_partition(
            &mut self,
            partition_key: PartitionKey,
            level: Level,
            vec: VectorRef<'_>,
            child_key: ChildKey,
        ) -> crate::store_error::Result<()> {
            self.inner
                .add_to_partition(partition_key, level, vec, child_key)
                .await
        }

        async fn add_to_partitions_batch(
            &mut self,
            level: Level,
            partitions: Vec<crate::txn::PartitionBatch>,
        ) -> crate::store_error::Result<crate::txn::AddToPartitionsBatchOutcome> {
            self.inner.add_to_partitions_batch(level, partitions).await
        }

        async fn remove_from_partition(
            &mut self,
            partition_key: PartitionKey,
            level: Level,
            child_key: ChildKey,
        ) -> crate::store_error::Result<()> {
            self.inner
                .remove_from_partition(partition_key, level, child_key)
                .await
        }

        async fn search_partitions(
            &mut self,
            to_search: &mut [PartitionToSearch],
            query_vector: VectorRef<'_>,
            search_set: &mut SearchSet,
            distance_metric: DistanceMetric,
        ) -> crate::store_error::Result<()> {
            self.inner
                .search_partitions(to_search, query_vector, search_set, distance_metric)
                .await
        }
    }

    #[test]
    fn test_index_options_fill_zero_defaults_overrides_zero_only() {
        let mut options = IndexOptions::new_deterministic(false, 1);
        options.min_partition_size = 0;
        options.base_beam_size = 0;
        options.max_delete_attempts = 0;

        options.max_partition_size = 1234;
        options.max_insert_attempts = 7;
        options.fill_zero_defaults();

        assert_eq!(
            options.min_partition_size,
            IndexOptions::DEFAULT_MIN_PARTITION_SIZE
        );
        assert_eq!(options.base_beam_size, IndexOptions::DEFAULT_BASE_BEAM_SIZE);
        assert_eq!(
            options.max_delete_attempts,
            IndexOptions::DEFAULT_MAX_DELETE_ATTEMPTS
        );

        assert_eq!(options.max_partition_size, 1234);
        assert_eq!(options.max_insert_attempts, 7);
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
            1,
        )
        .await
        .unwrap();

        mock_client.clear_for_update_trace();
        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
        let root_metadata_key: Key =
            encode_partition_meta_item_key(&prefix, ROOT_KEY, PartitionMetaItem::State).into();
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
    async fn test_batch_insert_reroutes_draining_for_split_on_write() {
        struct RejectOnceBatchWriteTxn<'a> {
            inner: &'a mut dyn Txn,
            rejected: bool,
            reject_partition_key: PartitionKey,
            reject_state_details: PartitionStateDetails,
        }

        #[async_trait]
        impl Txn for RejectOnceBatchWriteTxn<'_> {
            fn enable_txn_partition_cache(&mut self) {
                self.inner.enable_txn_partition_cache();
            }

            async fn get_applied_base_ts(
                &mut self,
            ) -> crate::store_error::Result<Option<crate::txn::AppliedBaseTs>> {
                self.inner.get_applied_base_ts().await
            }

            async fn put_applied_base_ts(
                &mut self,
                applied_base_ts: crate::txn::AppliedBaseTs,
            ) -> crate::store_error::Result<()> {
                self.inner.put_applied_base_ts(applied_base_ts).await
            }

            async fn get_index_state(
                &mut self,
            ) -> crate::store_error::Result<Option<crate::txn::IndexState>> {
                self.inner.get_index_state().await
            }

            async fn put_index_state(
                &mut self,
                index_state: crate::txn::IndexState,
            ) -> crate::store_error::Result<()> {
                self.inner.put_index_state(index_state).await
            }

            async fn get_incremental_owner_lease(
                &mut self,
            ) -> crate::store_error::Result<Option<crate::txn::IncrementalOwnerLease>> {
                self.inner.get_incremental_owner_lease().await
            }

            async fn put_incremental_owner_lease(
                &mut self,
                incremental_owner_lease: crate::txn::IncrementalOwnerLease,
            ) -> crate::store_error::Result<()> {
                self.inner
                    .put_incremental_owner_lease(incremental_owner_lease)
                    .await
            }

            async fn get_partition_metadata(
                &mut self,
                partition_key: PartitionKey,
                for_update: bool,
            ) -> crate::store_error::Result<PartitionMetadata> {
                self.inner
                    .get_partition_metadata(partition_key, for_update)
                    .await
            }

            async fn get_partition_state_details(
                &mut self,
                partition_key: PartitionKey,
                for_update: bool,
            ) -> crate::store_error::Result<(Level, PartitionStateDetails)> {
                self.inner
                    .get_partition_state_details(partition_key, for_update)
                    .await
            }

            async fn get_partition_centroid(
                &mut self,
                partition_key: PartitionKey,
                for_update: bool,
            ) -> crate::store_error::Result<Vector> {
                self.inner
                    .get_partition_centroid(partition_key, for_update)
                    .await
            }

            async fn add_to_partition(
                &mut self,
                partition_key: PartitionKey,
                level: Level,
                vec: VectorRef<'_>,
                child_key: ChildKey,
            ) -> crate::store_error::Result<()> {
                self.inner
                    .add_to_partition(partition_key, level, vec, child_key)
                    .await
            }

            async fn add_to_partitions_batch(
                &mut self,
                level: Level,
                partitions: Vec<crate::txn::PartitionBatch>,
            ) -> crate::store_error::Result<crate::txn::AddToPartitionsBatchOutcome> {
                if !self.rejected
                    && partitions
                        .iter()
                        .any(|(pk, _)| *pk == self.reject_partition_key)
                {
                    self.rejected = true;
                    return Ok(crate::txn::AddToPartitionsBatchOutcome::Retry {
                        partitions,
                        rejected: vec![crate::txn::BatchRejectedPartition {
                            partition_key: self.reject_partition_key,
                            state_details: Some(self.reject_state_details),
                        }],
                    });
                }

                self.inner.add_to_partitions_batch(level, partitions).await
            }

            async fn remove_from_partition(
                &mut self,
                partition_key: PartitionKey,
                level: Level,
                child_key: ChildKey,
            ) -> crate::store_error::Result<()> {
                self.inner
                    .remove_from_partition(partition_key, level, child_key)
                    .await
            }

            async fn search_partitions(
                &mut self,
                to_search: &mut [PartitionToSearch],
                query_vector: VectorRef<'_>,
                search_set: &mut SearchSet,
                distance_metric: DistanceMetric,
            ) -> crate::store_error::Result<()> {
                self.inner
                    .search_partitions(to_search, query_vector, search_set, distance_metric)
                    .await
            }
        }

        let store = new_mock_store_arc(1).await;
        let index = Index::new(
            store.clone(),
            1,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
            1,
        )
        .await
        .unwrap();

        let source_partition_key = 2;
        let target1 = 3;
        let target2 = 4;

        let root_metadata = PartitionMetadata::new_ready(SECOND_LEVEL, Vector::from(vec![0.0]));
        store
            .try_create_empty_partition(ROOT_KEY, &root_metadata)
            .await
            .unwrap();

        let source_metadata = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![0.0]));
        store
            .try_create_empty_partition(source_partition_key, &source_metadata)
            .await
            .unwrap();

        let target1_metadata = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![0.0]));
        store
            .try_create_empty_partition(target1, &target1_metadata)
            .await
            .unwrap();
        let target2_metadata = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![10.0]));
        store
            .try_create_empty_partition(target2, &target2_metadata)
            .await
            .unwrap();

        store
            .try_add_to_partition(
                ROOT_KEY,
                &[source_metadata.centroid.clone()],
                &[ChildKey::PartitionKey(source_partition_key)],
                &root_metadata,
            )
            .await
            .unwrap();

        let mut reject_state = PartitionStateDetails::default();
        reject_state.make_draining_for_split(target1, target2);

        let k1 = Bytes::from(vec![10u8]);
        let k2 = Bytes::from(vec![11u8]);
        let split_target_before = crate::metrics::SPFRESH_BATCH_INSERT_REROUTE_RECORDS_TOTAL
            .with_label_values(&["split_targets"])
            .get();
        store
            .run_transaction_typed({
                let index = index.clone();
                let records = vec![
                    (Vector::copy_from_f32(&[0.1]), k1.clone()),
                    (Vector::copy_from_f32(&[0.2]), k2.clone()),
                ];
                move |txn| {
                    let records = records.clone();
                    Box::pin(async move {
                        let mut txn = RejectOnceBatchWriteTxn {
                            inner: txn,
                            rejected: false,
                            reject_partition_key: source_partition_key,
                            reject_state_details: reject_state,
                        };
                        let mut ctx = Context::new(&mut txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        index.batch_insert(&mut ctx, records).await?;
                        assert_eq!(
                            ctx.query.init_for_insert_call_count(),
                            2,
                            "direct split-target reroute should reuse cached transformed vectors",
                        );
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        let source = store.try_get_partition(source_partition_key).await.unwrap();
        assert!(
            source.child_keys().is_empty(),
            "expected source partition to remain empty after reroute"
        );

        let target1_part = store.try_get_partition(target1).await.unwrap();
        let target2_part = store.try_get_partition(target2).await.unwrap();
        let contains_key = |partition: &crate::partition::Partition, key: &Bytes| {
            partition
                .child_keys()
                .iter()
                .any(|k| matches!(k, ChildKey::VectorKey(bytes) if bytes == key))
        };

        assert!(
            contains_key(&target1_part, &k1) && contains_key(&target1_part, &k2),
            "expected both inserted keys to be routed into the closest split target"
        );
        assert!(
            !contains_key(&target2_part, &k1) && !contains_key(&target2_part, &k2),
            "expected keys to avoid the farther split target"
        );
        let split_target_after = crate::metrics::SPFRESH_BATCH_INSERT_REROUTE_RECORDS_TOTAL
            .with_label_values(&["split_targets"])
            .get();
        let delta = split_target_after - split_target_before;
        // Metrics are global; other tests may record concurrently. Assert at
        // least our expected contribution.
        assert!(
            delta >= 2,
            "expected direct split-target reroute metric to count at least both rerouted records, delta={}",
            delta
        );
    }

    #[tokio::test]
    async fn test_reroute_to_split_targets_batches_centroid_fetches() {
        let store = new_mock_store_arc(1).await;
        let index = Index::new(
            store.clone(),
            1,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
            1,
        )
        .await
        .unwrap();

        let target1 = 2;
        let target2 = 3;
        store
            .try_create_empty_partition(
                target1,
                &PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![0.0])),
            )
            .await
            .unwrap();
        store
            .try_create_empty_partition(
                target2,
                &PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![10.0])),
            )
            .await
            .unwrap();

        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let centroid_gets = Arc::new(AtomicUsize::new(0));
                        let mut txn = CountCentroidGetTxn {
                            inner: txn,
                            centroid_gets: centroid_gets.clone(),
                        };
                        let mut ctx = Context::new(&mut txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        let record = crate::txn::PartitionBatchRecord {
                            child_key: ChildKey::VectorKey(Bytes::from(vec![11u8])),
                            encoded_vector_value: vec![1, 2, 3],
                            transformed_vector: Vector::copy_from_f32(&[0.0]),
                        };
                        let mut routed = std::collections::BTreeMap::new();
                        let mut state = PartitionStateDetails::default();
                        state.make_draining_for_split(target1, target2);

                        let res = index
                            .reroute_to_split_targets(
                                &mut ctx,
                                &mut routed,
                                ROOT_KEY,
                                ROOT_KEY,
                                vec![record],
                                Some(&state),
                            )
                            .await?;

                        assert!(res.is_none(), "expected split-target reroute to succeed");
                        assert_eq!(
                            routed.get(&target1).map(|batch| batch.records.len()),
                            Some(1),
                            "expected record to land in the closer split target"
                        );
                        assert_eq!(
                            centroid_gets.load(Ordering::Relaxed),
                            0,
                            "split-target reroute should not fetch target centroids one-by-one"
                        );
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_reroute_to_split_targets_falls_back_when_state_points_to_source() {
        let store = new_mock_store_arc(1).await;
        let index = Index::new(
            store.clone(),
            1,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
            1,
        )
        .await
        .unwrap();

        let source_partition_key = 2;
        let other_target = 3;
        store
            .try_create_empty_partition(
                source_partition_key,
                &PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![0.0])),
            )
            .await
            .unwrap();
        store
            .try_create_empty_partition(
                other_target,
                &PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![10.0])),
            )
            .await
            .unwrap();

        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        let record = crate::txn::PartitionBatchRecord {
                            child_key: ChildKey::VectorKey(Bytes::from(vec![11u8])),
                            encoded_vector_value: vec![1, 2, 3],
                            transformed_vector: Vector::copy_from_f32(&[0.0]),
                        };
                        let mut routed = std::collections::BTreeMap::new();
                        let mut state = PartitionStateDetails::default();
                        state.make_draining_for_split(source_partition_key, other_target);

                        let res = index
                            .reroute_to_split_targets(
                                &mut ctx,
                                &mut routed,
                                ROOT_KEY,
                                source_partition_key,
                                vec![record],
                                Some(&state),
                            )
                            .await?;

                        let records =
                            res.expect("malformed split target should fall back to search reroute");
                        assert_eq!(records.len(), 1);
                        assert!(
                            routed.is_empty(),
                            "malformed split target must not reroute directly back to the source"
                        );
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_batch_insert_reroute_via_search_counts_records() {
        struct RejectOnceBatchWriteTxn<'a> {
            inner: &'a mut dyn Txn,
            rejected: bool,
            reject_partition_key: PartitionKey,
            reject_state_details: PartitionStateDetails,
        }

        #[async_trait]
        impl Txn for RejectOnceBatchWriteTxn<'_> {
            fn enable_txn_partition_cache(&mut self) {
                self.inner.enable_txn_partition_cache();
            }

            async fn get_applied_base_ts(
                &mut self,
            ) -> crate::store_error::Result<Option<crate::txn::AppliedBaseTs>> {
                self.inner.get_applied_base_ts().await
            }

            async fn put_applied_base_ts(
                &mut self,
                applied_base_ts: crate::txn::AppliedBaseTs,
            ) -> crate::store_error::Result<()> {
                self.inner.put_applied_base_ts(applied_base_ts).await
            }

            async fn get_index_state(
                &mut self,
            ) -> crate::store_error::Result<Option<crate::txn::IndexState>> {
                self.inner.get_index_state().await
            }

            async fn put_index_state(
                &mut self,
                index_state: crate::txn::IndexState,
            ) -> crate::store_error::Result<()> {
                self.inner.put_index_state(index_state).await
            }

            async fn get_incremental_owner_lease(
                &mut self,
            ) -> crate::store_error::Result<Option<crate::txn::IncrementalOwnerLease>> {
                self.inner.get_incremental_owner_lease().await
            }

            async fn put_incremental_owner_lease(
                &mut self,
                incremental_owner_lease: crate::txn::IncrementalOwnerLease,
            ) -> crate::store_error::Result<()> {
                self.inner
                    .put_incremental_owner_lease(incremental_owner_lease)
                    .await
            }

            async fn get_partition_metadata(
                &mut self,
                partition_key: PartitionKey,
                for_update: bool,
            ) -> crate::store_error::Result<PartitionMetadata> {
                self.inner
                    .get_partition_metadata(partition_key, for_update)
                    .await
            }

            async fn get_partition_state_details(
                &mut self,
                partition_key: PartitionKey,
                for_update: bool,
            ) -> crate::store_error::Result<(Level, PartitionStateDetails)> {
                self.inner
                    .get_partition_state_details(partition_key, for_update)
                    .await
            }

            async fn get_partition_centroid(
                &mut self,
                partition_key: PartitionKey,
                for_update: bool,
            ) -> crate::store_error::Result<Vector> {
                self.inner
                    .get_partition_centroid(partition_key, for_update)
                    .await
            }

            async fn add_to_partition(
                &mut self,
                partition_key: PartitionKey,
                level: Level,
                vec: VectorRef<'_>,
                child_key: ChildKey,
            ) -> crate::store_error::Result<()> {
                self.inner
                    .add_to_partition(partition_key, level, vec, child_key)
                    .await
            }

            async fn add_to_partitions_batch(
                &mut self,
                level: Level,
                partitions: Vec<crate::txn::PartitionBatch>,
            ) -> crate::store_error::Result<crate::txn::AddToPartitionsBatchOutcome> {
                if !self.rejected
                    && partitions
                        .iter()
                        .any(|(pk, _)| *pk == self.reject_partition_key)
                {
                    self.rejected = true;
                    return Ok(crate::txn::AddToPartitionsBatchOutcome::Retry {
                        partitions,
                        rejected: vec![crate::txn::BatchRejectedPartition {
                            partition_key: self.reject_partition_key,
                            state_details: Some(self.reject_state_details),
                        }],
                    });
                }

                self.inner.add_to_partitions_batch(level, partitions).await
            }

            async fn remove_from_partition(
                &mut self,
                partition_key: PartitionKey,
                level: Level,
                child_key: ChildKey,
            ) -> crate::store_error::Result<()> {
                self.inner
                    .remove_from_partition(partition_key, level, child_key)
                    .await
            }

            async fn search_partitions(
                &mut self,
                to_search: &mut [PartitionToSearch],
                query_vector: VectorRef<'_>,
                search_set: &mut SearchSet,
                distance_metric: DistanceMetric,
            ) -> crate::store_error::Result<()> {
                self.inner
                    .search_partitions(to_search, query_vector, search_set, distance_metric)
                    .await
            }
        }

        let store = new_mock_store_arc(1).await;
        let index = Index::new(
            store.clone(),
            1,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
            1,
        )
        .await
        .unwrap();

        let source_partition_key = 2;
        let root_metadata = PartitionMetadata::new_ready(SECOND_LEVEL, Vector::from(vec![0.0]));
        store
            .try_create_empty_partition(ROOT_KEY, &root_metadata)
            .await
            .unwrap();

        let source_metadata = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![0.0]));
        store
            .try_create_empty_partition(source_partition_key, &source_metadata)
            .await
            .unwrap();

        store
            .try_add_to_partition(
                ROOT_KEY,
                &[source_metadata.centroid.clone()],
                &[ChildKey::PartitionKey(source_partition_key)],
                &root_metadata,
            )
            .await
            .unwrap();

        let search_before = crate::metrics::SPFRESH_BATCH_INSERT_REROUTE_RECORDS_TOTAL
            .with_label_values(&["search"])
            .get();
        store
            .run_transaction_typed({
                let index = index.clone();
                let records = vec![
                    (Vector::copy_from_f32(&[0.1]), Bytes::from(vec![12u8])),
                    (Vector::copy_from_f32(&[0.2]), Bytes::from(vec![13u8])),
                ];
                move |txn| {
                    let records = records.clone();
                    Box::pin(async move {
                        let mut txn = RejectOnceBatchWriteTxn {
                            inner: txn,
                            rejected: false,
                            reject_partition_key: source_partition_key,
                            reject_state_details: PartitionStateDetails::default(),
                        };
                        let mut ctx = Context::new(&mut txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        index.batch_insert(&mut ctx, records).await?;
                        assert_eq!(
                            ctx.query.init_for_insert_call_count(),
                            2,
                            "fresh-search reroute should reuse cached transformed vectors",
                        );
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();
        let search_after = crate::metrics::SPFRESH_BATCH_INSERT_REROUTE_RECORDS_TOTAL
            .with_label_values(&["search"])
            .get();
        let delta = search_after - search_before;
        // Metrics are global; other tests may record concurrently. Assert at
        // least our expected contribution.
        assert!(
            delta >= 2,
            "expected fresh-search reroute metric to count at least both rerouted records, delta={}",
            delta
        );
    }

    #[tokio::test]
    async fn test_batch_insert_route_updater_cache_keeps_partition_state_reason() {
        let store = new_mock_store_arc(1).await;
        let index = Index::new(
            store.clone(),
            1,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
            1,
        )
        .await
        .unwrap();

        let partition_key = 2;
        let mut metadata = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![0.0]));
        metadata.state_details.make_merging();
        store
            .try_create_empty_partition(partition_key, &metadata)
            .await
            .unwrap();

        store
            .run_transaction(Box::new(move |txn| {
                Box::pin(async move {
                    let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                    let result = SearchResult {
                        query_distance: 0.0,
                        error_bound: 0.0,
                        centroid_distance: 0.0,
                        parent_partition_key: ROOT_KEY,
                        child_key: ChildKey::PartitionKey(partition_key),
                        vector: None,
                    };

                    let mut updater = BatchInsertRouteUpdater::new();
                    let err1 = updater.call(&mut ctx, result.clone()).await.unwrap_err();
                    let err2 = updater.call(&mut ctx, result).await.unwrap_err();

                    for err in [err1, err2] {
                        match err {
                            crate::store_error::Error::ConditionFailed(
                                crate::store_error::ConditionFailedReason::PartitionStateDisallows {
                                    operation,
                                    state,
                                },
                            ) => {
                                assert_eq!(operation, "adding vectors");
                                assert_eq!(state, PartitionState::Merging);
                            }
                            other => panic!("unexpected error: {:?}", other),
                        }
                    }

                    Ok(())
                })
            }))
            .await
            .unwrap();

        drop(index);
    }

    #[tokio::test]
    async fn test_transform_vector_l2_is_identity_with_rot_none() {
        let store = new_mock_store_arc(3).await;
        let index = Index::new(
            store,
            3,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
            1,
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
    async fn test_new_rejects_min_partition_size_larger_than_max() {
        let store = new_mock_store_arc(1).await;
        let mut options = IndexOptions::new_deterministic(true, 1);
        options.min_partition_size = 10;
        options.max_partition_size = 4;

        let err = match Index::new(store, 1, DistanceMetric::L2Squared, 0, options, 1).await {
            Ok(_) => panic!("expected invalid min/max partition size config to fail"),
            Err(err) => err,
        };
        assert!(
            err.to_string()
                .contains("min_partition_size cannot exceed max_partition_size"),
            "unexpected error: {}",
            err
        );
    }

    #[tokio::test]
    async fn test_transform_vector_cosine_normalizes() {
        let store = new_mock_store_arc(2).await;
        let index = Index::new(
            store,
            2,
            DistanceMetric::Cosine,
            0,
            IndexOptions::new_deterministic(true, 1),
            1,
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
        let store = new_mock_store_arc(2).await;
        let mut options = IndexOptions::new_deterministic(true, 1);
        options.rot_algorithm = RotAlgorithm::Matrix;
        let index = Index::new(store.clone(), 2, DistanceMetric::L2Squared, 7, options, 1)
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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

        let child_key = ChildKey::VectorKey(Bytes::from(vec![1]));
        let stored_value = store
            .get_vector_value_for_tests(ROOT_KEY, LEAF_LEVEL, &child_key)
            .await
            .unwrap()
            .expect("stored value missing");
        let expected_value =
            crate::quantize::rabitq::encode_leaf_value_rabitq(VectorRef::from_f32(&transformed));
        assert_eq!(stored_value, expected_value);

        let results = store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        let mut search_set = search_set_with_limit(1);
                        search_set.include_vectors = true;
                        index
                            .search(
                                &mut ctx,
                                VectorRef::from_f32(&original),
                                &mut search_set,
                                SearchOptions::default(),
                            )
                            .await?;
                        Ok(drain_search_set(&mut search_set))
                    })
                }
            })
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].child_key, child_key);
        assert!(results[0].vector.is_none());
    }

    #[tokio::test]
    async fn test_fallback_on_targets_drops_vectors_when_disabled() {
        let store = new_mock_store_arc(2).await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
            1,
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, SECOND_LEVEL);
                        ctx.query.init_original(
                            DistanceMetric::L2Squared,
                            VectorRef::from_f32(&[0.0, 0.0]),
                            &index.rot,
                        );

                        let mut search_set = search_set_with_limit(2);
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
                        Ok(drain_search_set(&mut search_set))
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|r| r.vector.is_none()));
    }

    #[tokio::test]
    async fn test_fallback_on_targets_batches_split_target_centroid_fetches() {
        let store = new_mock_store_arc(2).await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
            1,
        )
        .await
        .unwrap();

        let target1 = 2;
        let target2 = 3;
        store
            .try_create_empty_partition(
                target1,
                &PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![0.0, 0.0])),
            )
            .await
            .unwrap();
        store
            .try_create_empty_partition(
                target2,
                &PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![10.0, 0.0])),
            )
            .await
            .unwrap();

        let (results, rpc_stats) = store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let centroid_gets = Arc::new(AtomicUsize::new(0));
                        let mut txn = CountCentroidGetTxn {
                            inner: txn,
                            centroid_gets: centroid_gets.clone(),
                        };
                        let mut ctx =
                            Context::new(&mut txn, DistanceMetric::L2Squared, SECOND_LEVEL);
                        ctx.query.init_original(
                            DistanceMetric::L2Squared,
                            VectorRef::from_f32(&[0.0, 0.0]),
                            &index.rot,
                        );

                        let mut search_set = search_set_with_limit(2);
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

                        Ok::<_, crate::store_error::Error>((
                            drain_search_set(&mut search_set),
                            centroid_gets.load(Ordering::Relaxed),
                        ))
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(results.len(), 2);
        assert_eq!(
            rpc_stats, 0,
            "split fallback should not fetch target centroids one-by-one"
        );
    }

    #[tokio::test]
    async fn test_fallback_on_targets_merging_routes_to_ready_siblings() {
        let store = new_mock_store_arc(2).await;

        let mut options = IndexOptions::new_deterministic(true, 1);
        options.base_beam_size = 2;

        let root_metadata =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::from(vec![0.0, 0.0]));
        store
            .try_create_empty_partition(ROOT_KEY, &root_metadata)
            .await
            .unwrap();

        let index = Index::new(store.clone(), 2, DistanceMetric::L2Squared, 0, options, 1)
            .await
            .unwrap();

        let source_partition_key = store.make_partition_key().await.unwrap();
        store
            .try_create_empty_partition(
                source_partition_key,
                &PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![0.0, 0.0])),
            )
            .await
            .unwrap();

        let sibling_best = store.make_partition_key().await.unwrap();
        store
            .try_create_empty_partition(
                sibling_best,
                &PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![0.0, 0.0])),
            )
            .await
            .unwrap();

        let sibling_worse = store.make_partition_key().await.unwrap();
        store
            .try_create_empty_partition(
                sibling_worse,
                &PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![10.0, 0.0])),
            )
            .await
            .unwrap();

        let sibling_not_addable = store.make_partition_key().await.unwrap();
        let mut sibling_not_addable_meta =
            PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![5.0, 0.0]));
        sibling_not_addable_meta.state_details.make_merging();
        store
            .try_create_empty_partition(sibling_not_addable, &sibling_not_addable_meta)
            .await
            .unwrap();

        store
            .try_add_to_partition(
                ROOT_KEY,
                &[
                    Vector::from(vec![0.0, 0.0]),
                    Vector::from(vec![0.0, 0.0]),
                    Vector::from(vec![10.0, 0.0]),
                    Vector::from(vec![5.0, 0.0]),
                ],
                &[
                    ChildKey::PartitionKey(source_partition_key),
                    ChildKey::PartitionKey(sibling_best),
                    ChildKey::PartitionKey(sibling_worse),
                    ChildKey::PartitionKey(sibling_not_addable),
                ],
                &root_metadata,
            )
            .await
            .unwrap();

        let results = store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        ctx.query.init_for_insert(
                            DistanceMetric::L2Squared,
                            VectorRef::from_f32(&[0.0, 0.0]),
                            &index.rot,
                        );
                        ctx.query.set_leaf_vectors_randomized(true);

                        let mut search_set = search_set_with_limit(4);
                        search_set.include_vectors = false;

                        let mut state = PartitionStateDetails::default();
                        state.make_merging();

                        index
                            .fallback_on_targets(
                                &mut ctx,
                                &mut search_set,
                                ROOT_KEY,
                                source_partition_key,
                                state,
                            )
                            .await?;
                        Ok(drain_search_set(&mut search_set))
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].child_key, ChildKey::PartitionKey(sibling_best));
        assert_eq!(results[1].child_key, ChildKey::PartitionKey(sibling_worse));
        assert!(results.iter().all(|r| r.vector.is_none()));
    }

    #[tokio::test]
    async fn test_insert_search_delete_root_leaf_round_trip() {
        let store = new_mock_store_arc(2).await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
            1,
        )
        .await
        .unwrap();

        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        let mut search_set = search_set_with_limit(10);
                        index
                            .search(
                                &mut ctx,
                                VectorRef::from_f32(&[0.0, 0.0]),
                                &mut search_set,
                                SearchOptions::default(),
                            )
                            .await?;
                        Ok(drain_search_set(&mut search_set))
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        let mut search_set = search_set_with_limit(10);
                        index
                            .search(
                                &mut ctx,
                                VectorRef::from_f32(&[0.0, 0.0]),
                                &mut search_set,
                                SearchOptions::default(),
                            )
                            .await?;
                        Ok(drain_search_set(&mut search_set))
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
            1,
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        let mut search_set = search_set_with_limit(5);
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        let mut search_set = search_set_with_limit(50);
                        index
                            .search(&mut ctx, query, &mut search_set, SearchOptions::default())
                            .await?;
                        Ok(drain_search_set(&mut search_set))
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
            1,
        )
        .await
        .unwrap();

        let results = store2
            .run_transaction_typed({
                let index = index2.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        let mut search_set = search_set_with_limit(50);
                        index
                            .search(&mut ctx, query, &mut search_set, SearchOptions::default())
                            .await?;
                        Ok(drain_search_set(&mut search_set))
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
        let store = new_mock_store_arc(2).await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
            1,
        )
        .await
        .unwrap();

        let result = store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
        let store = new_mock_store_arc(2).await;

        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
            1,
        )
        .await
        .unwrap();

        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
        let store = new_mock_store_arc(2).await;
        // Use deterministic mode with no background workers so we can observe
        // queued fixups via `next_fixup()` without racing a worker.
        let mut opts = IndexOptions::new_deterministic(true, 0);
        opts.max_partition_size = 2;
        opts.min_partition_size = 2;
        let index = Index::new(store.clone(), 2, DistanceMetric::L2Squared, 0, opts, 1)
            .await
            .unwrap();

        // First insert should not enqueue a split.
        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
        assert_eq!(index.pending_fixup_count(), 0);

        // Second insert brings the partition to max size, but the store-level count
        // is read outside the transaction, so the split fixup can be observed on
        // a subsequent operation.
        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
        assert_eq!(index.pending_fixup_count(), 0);

        // Third insert should observe the partition as oversized and enqueue exactly
        // one split.
        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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

        assert_eq!(index.pending_fixup_count(), 1);

        // `next_fixup()` blocks in deterministic mode unless a `process()` caller
        // is waiting. Start one and abort it once we have observed the fixup.
        let (close_tx, close_rx) = tokio::sync::watch::channel(());
        let fp = index.fixups_arc();
        let process_task = tokio::spawn(async move {
            fp.process(close_rx).await;
        });
        tokio::task::yield_now().await;

        let fixup = tokio::time::timeout(Duration::from_secs(1), index.fixups().next_fixup())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fixup.typ, FixupType::Split);
        assert_eq!(fixup.partition_key, ROOT_KEY);
        drop(close_tx);
        process_task.await.unwrap();

        // Further inserts should not enqueue duplicate split fixups for the same
        // partition.
        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
        let state = index.fixups().queue_state().await;
        assert_eq!(state.pending_fixups, 1);
        assert_eq!(state.queued_fixups, 0);
    }

    #[tokio::test]
    async fn test_insert_enqueues_source_split_fixup_for_oversized_updating_partition() {
        let store = new_mock_store_arc(2).await;
        // Disable deterministic mode so `next_fixup` doesn't block, and prevent
        // worker spawning so we can observe queued fixups.
        let mut opts = IndexOptions::new_deterministic(false, 0);
        opts.max_partition_size = 2;
        opts.min_partition_size = 2;
        let index = Index::new(store.clone(), 2, DistanceMetric::L2Squared, 0, opts, 1)
            .await
            .unwrap();

        // Root at level 2 routes all inserts to a single leaf partition in
        // `Updating` state.
        let leaf_key = 142;
        let source_key = 93;

        let root_metadata =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::from(vec![0.0, 0.0]));
        store
            .try_create_empty_partition(ROOT_KEY, &root_metadata)
            .await
            .unwrap();

        let mut leaf_metadata =
            PartitionMetadata::new_ready(LEAF_LEVEL, Vector::from(vec![0.0, 0.0]));
        leaf_metadata.state_details.make_updating(source_key);
        store
            .try_create_empty_partition(leaf_key, &leaf_metadata)
            .await
            .unwrap();

        store
            .try_add_to_partition(
                ROOT_KEY,
                &[leaf_metadata.centroid.clone()],
                &[ChildKey::PartitionKey(leaf_key)],
                &root_metadata,
            )
            .await
            .unwrap();

        // Pre-populate the partition so the committed count is at max size.
        store
            .try_add_to_partition(
                leaf_key,
                &[Vector::from(vec![1.0, 0.0]), Vector::from(vec![2.0, 0.0])],
                &[
                    ChildKey::VectorKey(Bytes::from(vec![1u8])),
                    ChildKey::VectorKey(Bytes::from(vec![2u8])),
                ],
                &leaf_metadata,
            )
            .await
            .unwrap();

        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        index
                            .insert(
                                &mut ctx,
                                VectorRef::from_f32(&[3.0, 0.0]),
                                Bytes::from(vec![3u8]),
                            )
                            .await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        let fixup = tokio::time::timeout(Duration::from_millis(50), index.fixups().next_fixup())
            .await
            .unwrap()
            .expect("expected source split fixup");
        assert_eq!(fixup.typ, crate::fixup::processor::FixupType::Split);
        assert_eq!(fixup.parent_partition_key, ROOT_KEY);
        assert_eq!(fixup.partition_key, source_key);
    }

    #[tokio::test]
    async fn test_batch_insert_enqueues_split_fixup_without_subsequent_insert() {
        let store = new_mock_store_arc(2).await;
        // Use deterministic mode with no background workers so we can observe
        // queued fixups via `next_fixup()` without racing a worker.
        let mut opts = IndexOptions::new_deterministic(true, 0);
        opts.max_partition_size = 2;
        opts.min_partition_size = 2;
        let index = Index::new(store.clone(), 2, DistanceMetric::L2Squared, 0, opts, 1)
            .await
            .unwrap();

        // Batch insert disables the per-record "partition count" check, so it must
        // enqueue split fixups itself. Insert `max_partition_size+1` vectors in one
        // transaction to ensure we exceed the max without requiring a subsequent
        // insert operation to observe the oversized partition.
        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        index
                            .batch_insert(
                                &mut ctx,
                                vec![
                                    (Vector::copy_from_f32(&[1.0, 0.0]), Bytes::from(vec![1])),
                                    (Vector::copy_from_f32(&[2.0, 0.0]), Bytes::from(vec![2])),
                                    (Vector::copy_from_f32(&[3.0, 0.0]), Bytes::from(vec![3])),
                                ],
                            )
                            .await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(index.pending_fixup_count(), 1);

        let (close_tx, close_rx) = tokio::sync::watch::channel(());
        let fp = index.fixups_arc();
        let process_task = tokio::spawn(async move {
            fp.process(close_rx).await;
        });
        tokio::task::yield_now().await;

        let fixup = tokio::time::timeout(Duration::from_secs(1), index.fixups().next_fixup())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fixup.typ, FixupType::Split);
        assert_eq!(fixup.partition_key, ROOT_KEY);
        assert_eq!(fixup.parent_partition_key, INVALID_KEY);

        drop(close_tx);
        process_task.await.unwrap();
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

        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 0, opts, 1)
            .await
            .unwrap();

        // Insert 4 vectors in separate transactions so the root is eligible for
        // splitting without enqueuing split fixups via the per-insert check.
        for i in 0..4u8 {
            put_base_table_vector_row(store.as_ref(), 1, &[i], &[i as f32])
                .await
                .unwrap();
            store
                .run_transaction_typed({
                    let index = index.clone();
                    move |txn| {
                        Box::pin(async move {
                            let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        let r0 = index
                            .search_for_insert(&mut ctx, VectorRef::from_f32(&[0.0]))
                            .await?;
                        let r1 = index
                            .search_for_insert(&mut ctx, VectorRef::from_f32(&[3.0]))
                            .await?;
                        let pk0 = r0
                            .child_key
                            .to_partition_key()
                            .expect("expected partition key result");
                        let pk1 = r1
                            .child_key
                            .to_partition_key()
                            .expect("expected partition key result");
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
    async fn test_concurrent_batch_insert_does_not_deadlock() {
        use std::collections::{HashSet, VecDeque};

        async fn collect_tree_keys(store: &KvStore) -> Vec<Bytes> {
            let mut out: Vec<Bytes> = Vec::new();
            let mut visited: HashSet<u64> = HashSet::new();
            let mut queue: VecDeque<u64> = VecDeque::new();
            queue.push_back(ROOT_KEY);

            while let Some(partition_key) = queue.pop_front() {
                if !visited.insert(partition_key) {
                    continue;
                }
                let partition = store.try_get_partition(partition_key).await.unwrap();
                assert_eq!(
                    partition.metadata().state_details.state,
                    crate::partition_meta::PartitionState::Ready,
                    "partition {} not ready: {}",
                    partition_key,
                    partition.metadata().state_details
                );

                if partition.level() == LEAF_LEVEL {
                    for child in partition.child_keys() {
                        match child {
                            ChildKey::VectorKey(key) => out.push(key.clone()),
                            ChildKey::PartitionKey(child_pk) => panic!(
                                "leaf partition {} unexpectedly contains child partition {}",
                                partition_key, child_pk
                            ),
                        }
                    }
                    continue;
                }

                for child in partition.child_keys() {
                    match child {
                        ChildKey::PartitionKey(pk) => queue.push_back(*pk),
                        ChildKey::VectorKey(key) => panic!(
                            "internal partition {} unexpectedly contains vector key {:?}",
                            partition_key, key
                        ),
                    }
                }
            }

            out
        }

        let store = new_mock_store_arc(1).await;

        let mut opts = IndexOptions::new_deterministic(true, 1);
        opts.max_partition_size = 4;
        opts.min_partition_size = 2;
        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 0, opts, 1)
            .await
            .unwrap();

        // Seed data so the root can be split into multiple leaf partitions.
        for i in 0..4u8 {
            put_base_table_vector_row(store.as_ref(), 1, &[i], &[i as f32])
                .await
                .unwrap();
            store
                .run_transaction_typed({
                    let index = index.clone();
                    move |txn| {
                        Box::pin(async move {
                            let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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

        // Identify two different leaf partitions.
        let (pk_a, pk_b) = store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        let r0 = index
                            .search_for_insert(&mut ctx, VectorRef::from_f32(&[0.0]))
                            .await?;
                        let r1 = index
                            .search_for_insert(&mut ctx, VectorRef::from_f32(&[3.0]))
                            .await?;
                        let pk0 = r0
                            .child_key
                            .to_partition_key()
                            .expect("expected partition key result");
                        let pk1 = r1
                            .child_key
                            .to_partition_key()
                            .expect("expected partition key result");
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

        for (key, vec) in [
            (10u8, [0.0f32]),
            (11u8, [3.0f32]),
            (12u8, [3.0f32]),
            (13u8, [0.0f32]),
        ] {
            put_base_table_vector_row(store.as_ref(), 1, &[key], &vec)
                .await
                .unwrap();
        }

        // Run two concurrent batch inserts that *would* deadlock if batch_insert
        // acquired partition locks in record order.
        let barrier = Arc::new(Barrier::new(3));
        let task_a = tokio::spawn({
            let store = store.clone();
            let index = index.clone();
            let barrier = barrier.clone();
            async move {
                barrier.wait().await;
                store
                    .run_transaction_typed(move |txn| {
                        Box::pin(async move {
                            let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                            index
                                .batch_insert(
                                    &mut ctx,
                                    vec![
                                        (Vector::copy_from_f32(&[0.0]), Bytes::from(vec![10])),
                                        (Vector::copy_from_f32(&[3.0]), Bytes::from(vec![11])),
                                    ],
                                )
                                .await?;
                            Ok(())
                        })
                    })
                    .await
            }
        });
        let task_b = tokio::spawn({
            let store = store.clone();
            let index = index.clone();
            let barrier = barrier.clone();
            async move {
                barrier.wait().await;
                store
                    .run_transaction_typed(move |txn| {
                        Box::pin(async move {
                            let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                            index
                                .batch_insert(
                                    &mut ctx,
                                    vec![
                                        (Vector::copy_from_f32(&[3.0]), Bytes::from(vec![12])),
                                        (Vector::copy_from_f32(&[0.0]), Bytes::from(vec![13])),
                                    ],
                                )
                                .await?;
                            Ok(())
                        })
                    })
                    .await
            }
        });

        barrier.wait().await;
        tokio::time::timeout(Duration::from_secs(2), async {
            task_a.await.unwrap().unwrap();
            task_b.await.unwrap().unwrap();
        })
        .await
        .expect("concurrent batch_insert should not deadlock");

        let keys = collect_tree_keys(&store).await;
        let key_set: HashSet<Bytes> = keys.iter().cloned().collect();
        for key in [
            Bytes::from(vec![10]),
            Bytes::from(vec![11]),
            Bytes::from(vec![12]),
            Bytes::from(vec![13]),
        ] {
            assert!(key_set.contains(&key), "missing inserted key {:?}", key);
        }
    }

    #[tokio::test]
    async fn test_insert_blocks_when_root_metadata_locked() {
        let store = new_mock_store_arc(1).await;
        let opts = IndexOptions::new_deterministic(true, 1);
        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 0, opts, 1)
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
                            txn.get_partition_state_details(ROOT_KEY, true /* for_update */)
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
                            let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
        let store = new_mock_store_arc(1).await;
        let mut opts = IndexOptions::new_deterministic(true, 1);
        opts.max_partition_size = 4;
        opts.min_partition_size = 2;
        opts.stalled_op_timeout = Duration::from_millis(5);
        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 42, opts, 1)
            .await
            .unwrap();

        // Seed a few vectors so the root exists and is eligible for splitting.
        for i in 0..4u8 {
            put_base_table_vector_row(store.as_ref(), 1, &[i], &[i as f32])
                .await
                .unwrap();
        }
        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
        put_base_table_vector_row(store.as_ref(), 1, inserted_key.as_ref(), &[0.25f32])
            .await
            .unwrap();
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
                            let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
        use std::collections::HashSet;

        let store = new_mock_store_arc(1).await;
        let mut opts = IndexOptions::new_deterministic(false, 1);
        opts.max_partition_size = 4;
        opts.min_partition_size = 2;

        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 0, opts, 1)
            .await
            .unwrap();

        // Insert 4 vectors in separate transactions so the root is at max size.
        for i in 0..4u8 {
            put_base_table_vector_row(store.as_ref(), 1, &[i], &[i as f32])
                .await
                .unwrap();
            store
                .run_transaction_typed({
                    let index = index.clone();
                    move |txn| {
                        Box::pin(async move {
                            let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
        put_base_table_vector_row(store.as_ref(), 1, &[4u8], &[4.0f32])
            .await
            .unwrap();
        let (insert_ready_tx, insert_ready_rx) = oneshot::channel::<()>();
        let (release_insert_tx, release_insert_rx) = oneshot::channel::<()>();
        let mut insert_task = tokio::spawn({
            let store = store.clone();
            let index = index.clone();
            async move {
                store
                    .run_transaction_typed(move |txn| {
                        Box::pin(async move {
                            let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
                if index.pending_fixup_count() >= 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("expected root split fixup to be enqueued");

        // Split cannot complete while the insert transaction holds the root metadata
        // lock.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), async {
                loop {
                    if index.pending_fixup_count() == 0 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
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
                if index.pending_fixup_count() == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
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
        let store = new_mock_store_arc(1).await;
        let mut opts = IndexOptions::new_deterministic(true, 1);
        opts.max_partition_size = 4;
        opts.min_partition_size = 2;

        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 0, opts, 1)
            .await
            .unwrap();

        // Insert max_partition_size+1 vectors to trigger a root split fixup.
        for i in 0..5u8 {
            put_base_table_vector_row(store.as_ref(), 1, &[i], &[i as f32])
                .await
                .unwrap();
        }
        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        index
                            .search_for_insert(&mut ctx, VectorRef::from_f32(&[0.0]))
                            .await
                    })
                }
            })
            .await
            .unwrap();
        assert_eq!(root_target.child_key, ChildKey::PartitionKey(ROOT_KEY));

        assert!(
            index.pending_fixup_count() > 0,
            "expected root split fixup to be queued"
        );
        index.process_fixups().await;
        assert_eq!(index.pending_fixup_count(), 0);

        let root = store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root.level(), crate::partition_meta::SECOND_LEVEL);
        assert_eq!(root.count(), 2);

        // Verify all keys are still searchable after the root split.
        let keys_after_root_split: std::collections::HashSet<Vec<u8>> = store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        let mut search_set = search_set_with_limit(16);
                        index
                            .search(
                                &mut ctx,
                                VectorRef::from_f32(&[0.0]),
                                &mut search_set,
                                SearchOptions::new(32),
                            )
                            .await?;
                        let results = drain_search_set(&mut search_set);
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

        for i in 0..needed {
            let key = [100u8 + (i as u8)];
            put_base_table_vector_row(store.as_ref(), 1, &key, &[target_centroid])
                .await
                .unwrap();
        }
        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        index
                            .search_for_insert(&mut ctx, VectorRef::from_f32(&[target_centroid]))
                            .await
                    })
                }
            })
            .await
            .unwrap();
        assert_eq!(leaf_target.child_key, ChildKey::PartitionKey(target_pk));

        assert!(
            index.pending_fixup_count() > 0,
            "expected leaf split fixup to be queued"
        );
        index.process_fixups().await;
        assert_eq!(index.pending_fixup_count(), 0);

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
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        let mut search_set = search_set_with_limit(64);
                        index
                            .search(
                                &mut ctx,
                                VectorRef::from_f32(&[0.0]),
                                &mut search_set,
                                SearchOptions::new(32),
                            )
                            .await?;
                        let results = drain_search_set(&mut search_set);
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

        // Fixups should be fully drained after `process_fixups`.
        let pending = index.pending_fixup_count();
        if pending != 0 {
            let root = store.try_get_partition(ROOT_KEY).await.unwrap();
            let mut leaves = Vec::new();
            for k in root.child_keys() {
                if let ChildKey::PartitionKey(pk) = k {
                    let leaf = store.try_get_partition(*pk).await.unwrap();
                    leaves.push((*pk, leaf.count(), leaf.metadata().state_details));
                }
            }
            leaves.sort_by_key(|(pk, ..)| *pk);
            panic!(
                "expected no pending fixups, got {}. leaf partitions: {:?}",
                pending, leaves
            );
        }
    }
}
