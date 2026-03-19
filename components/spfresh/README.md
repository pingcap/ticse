# SPFresh: TiKV Vector Index (`spfresh`)

`spfresh` is TiKV's SPFresh-style approximate nearest-neighbor (ANN) vector index.
It is designed for distributed storage on top of TiKV transactions, with online updates and transaction-friendly maintenance.

## Current Status

- Split fixups are implemented and used in production paths.
- Merge fixups are implemented for non-root partitions and executed by workers.
- Leaf partition payloads are stored as RaBitQ7-quantized bytes in storage/ROT space; exact distances require fetching original vectors from the base table (rerank).

## Mental model

- The index is a K-means tree of **partitions**.
- Leaf partitions store user vectors keyed by `ChildKey::VectorKey` (typically the primary-key bytes of the source row).
- Interior partitions store child-partition centroids keyed by `ChildKey::PartitionKey`.
- Foreground operations (insert/search/delete) are synchronous; oversized partitions are split by background **fixups**.
- During splits, temporary duplicate keys are expected; query correctness relies on `SearchSet` de-duplication by `ChildKey`.

## Key Modules

- `src/index.rs`: main API (`Index`, `Context`, `IndexOptions`, `SearchOptions`)
- `src/searcher.rs`: tree traversal and beam search
- `src/search_set.rs`: candidate set, ranking, and de-duplication
- `src/partition_meta.rs`: partition state machine and metadata types
- `src/fixup/`: background split/merge fixup processor and worker
- `src/encoding.rs`: key/value encoding for vectors and metadata
- `src/store.rs` + `src/txn.rs`: storage/transaction traits
- `src/kvstore.rs` + `src/kvtxn.rs`: TiKV-backed store/txn implementations
- `src/partition_cache.rs`: process-local partition cache for snapshot reads
- `src/index_manager.rs`: process-local index lifecycle manager

## Public API Surface

Main entry points are module-based (most are not re-exported from crate root):

- `spfresh::index::{Index, Context, IndexOptions, SearchOptions}`
- `spfresh::search_set::{SearchSet, SearchResult}`
- `spfresh::store::Store`
- `spfresh::txn::Txn`
- `spfresh::index_manager::{IndexManager, IndexKey, IndexInitConfig}`
- `spfresh::kvstore::KvStore` (TiKV-backed `Store` implementation)

## Minimal Transactional Example

```rust
use std::sync::Arc;

use anyhow::Result;
use bytes::Bytes;
use spfresh::{
    DistanceMetric, VectorRef,
    fixup::processor::DEFAULT_MAX_FIXUPS,
    index::{Context as IndexContext, Index, IndexOptions, SearchOptions},
    kv_client_mock::MockKvTxnClient,
    kv_txn_client::KvTxnClientTrait,
    kvstore::KvStore,
    partition_meta::LEAF_LEVEL,
    rot::RotAlgorithm,
    search_set::SearchSet,
    store::Store,
};

async fn demo() -> Result<()> {
    // `MockKvTxnClient` is an in-memory KV mock used by tests and examples.
    let client = MockKvTxnClient::new();
    let kv_store = Arc::new(KvStore::new(Box::new(client.clone()), 1, 1, 1, 4).await?);

    let options = IndexOptions {
        rot_algorithm: RotAlgorithm::Matrix,
        min_partition_size: 16,
        max_partition_size: 128,
        base_beam_size: 8,
        is_deterministic: true,
        max_workers: 1,
        max_fixups: DEFAULT_MAX_FIXUPS,
        stalled_op_timeout: IndexOptions::DEFAULT_STALLED_OP_TIMEOUT,
        max_insert_attempts: IndexOptions::DEFAULT_MAX_INSERT_ATTEMPTS,
        max_delete_attempts: IndexOptions::DEFAULT_MAX_DELETE_ATTEMPTS,
    };

    let index = Index::new(
        kv_store.clone(),
        4,
        DistanceMetric::L2Squared,
        42,
        options,
        1, // vector column id in the base table.
    )
    .await?;

    // Insert in a transaction.
    kv_store
        .run_transaction(Box::new({
            let index = index.clone();
            move |txn| {
                Box::pin(async move {
                    let mut ctx = IndexContext::new(txn, index.distance_metric(), LEAF_LEVEL);
                    index
                        .insert(
                            &mut ctx,
                            VectorRef::from_f32(&[1.0, 2.0, 3.0, 4.0]),
                            Bytes::from("k1"),
                        )
                        .await?;
                    Ok(())
                })
            }
        }))
        .await?;

    // Search in a snapshot transaction (read-only).
    let read_ts = client.current_timestamp().await?;
    kv_store
        .run_snapshot_transaction_at(read_ts, Box::new({
            let index = index.clone();
            move |txn| {
                Box::pin(async move {
                    let mut ctx = IndexContext::new(txn, index.distance_metric(), LEAF_LEVEL);
                    let mut set = SearchSet::new();
                    set.max_results = 5;
                    set.include_vectors = false;

                    index
                        .search(
                            &mut ctx,
                            VectorRef::from_f32(&[1.0, 2.0, 3.0, 4.0]),
                            &mut set,
                            {
                                let mut opts = SearchOptions::new(32);
                                // Read-only search should avoid enqueuing fixups on the hot path.
                                opts.allow_fixups = false;
                                opts
                            },
                        )
                        .await?;

                    let results = set.pop_results();
                    println!("got {} results", results.len());
                    Ok(())
                })
            }
        }))
        .await?;

    Ok(())
}
```

## Important Runtime Notes

- `SearchSet::max_results` defaults to `0`; set it explicitly before calling `pop_results()`.
- `SearchSet::include_vectors` defaults to `false`. Interior results can include centroid vectors when enabled, but leaf results never include vectors—fetch base-table vectors when you need exact row vectors (rerank/return).
- `SearchOptions::allow_fixups` defaults to `true`. For latency-sensitive read-only searches, set it to `false` to avoid enqueuing fixups on the hot path.
- `IndexOptions` does not implement `Default`; provide all fields.
- `Index::new` fills only a subset of zero values:
  - `min_partition_size`, `max_partition_size`, `base_beam_size`
  - `max_insert_attempts`, `max_delete_attempts`
  - plus runtime fallback for `max_workers`/`max_fixups`.
- When SPFresh is hosted in `tikv-worker`, the partition cache is shared across
  all indexes owned by the process-local `IndexManager`; total capacity comes
  from worker config, not persisted index config.
- Direct `KvStore::new` / `KvStore::open_existing` calls do not install a
  process-local partition cache by default.
- `KvStore::new` initializes index-scoped metadata (partition-id allocator). Root partition metadata is created lazily by write/locking paths.

## Tests

Run from workspace root.

```bash
# Unit tests
cargo test --package spfresh --lib

# Integration test harness (bulk_load + ddt + dataset modules)
cargo test --package spfresh --test lib

# End-to-end metric/ROT integration tests
cargo test --package spfresh --test rot_distance

# Focused DDT action tests
cargo test --package spfresh --test lib -- ddt::datadriven_action_tests -- --nocapture

# Focused DDT recall tests
cargo test --package spfresh --test lib -- ddt::datadriven_recall_tests -- --nocapture

# Rewrite DDT expected outputs
SPFRESH_DDT_UPDATE=1 cargo test --package spfresh --test lib -- ddt::datadriven_action_tests
```

## Maintainer Docs

- Development guidance for agents/contributors: `components/spfresh/AGENTS.md`
- Design rationale and invariants: `components/spfresh/MAINTAINER_GUIDE.md`
