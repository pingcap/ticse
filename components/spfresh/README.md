# SPFresh: Distributed Vector Index for TiKV

`spfresh` implements a scalable, updatable, and distributed vector index for TiKV, based on the Microsoft's **SPFresh**. It enables TiDB/TiKV to perform efficient Approximate Nearest Neighbor (ANN) searches over massive datasets with high freshness and accuracy.

## Overview

Traditional vector indexes (like HNSW or DiskANN) are often monolithic and difficult to scale or update in real-time in a distributed environment. `spfresh` addresses this by:

1.  **Partitioning**: Vectors are grouped into small "leaf partitions" (typically ~100 vectors).
2.  **K-Means Tree**: Partitions are indexed by a balanced K-means tree structure.
3.  **ROT Space**: All vectors are stored and searched in a **Randomized Orthogonal Transform (ROT)** space. This "smears" vector information across all dimensions, reducing skew and making quantization (future work) more effective.
4.  **Background Maintenance**: Structural changes (splitting over-full partitions or merging under-filled ones) happen asynchronously via "fixup" tasks, ensuring foreground write latency remains low.

## Key Features

*   **Distributed**: Built on top of TiKV's transactional Key-Value store.
*   **Real-time**: Inserts and deletes are immediately visible (eventual consistency for optimal tree structure).
*   **Concurrency**: Uses optimistic concurrency control (CAS/Conditional Put) for partition metadata updates, allowing high concurrent throughput.
*   **Multiple Distance Metric Support**: Supports `L2Squared`, `Cosine`, and `InnerProduct` distances.

## Directory Structure & File Guide

This component is organized to separate the logical index structure from the underlying physical storage.

### Core Index Logic
*   **`src/lib.rs`**: Crate root, module exports.
*   **`src/index.rs`**: The main entry point. Defines the `Index` struct, `IndexOptions`, and orchestrates high-level operations (insert, search, delete).
*   **`src/index_meta.rs`**: Defines global index metadata keys (e.g., max partition ID).
*   **`src/vector.rs`**: Defines `Vector` types and core distance math (`L2Squared`, `Dot`, `Cosine`). Uses `simsimd` for SIMD acceleration.
*   **`src/rot.rs`**: Implements **Random Orthogonal Transformation**. Handles the transformation of query vectors and raw data vectors to/from ROT space.

### Partition Management
*   **`src/partition.rs`**: Represents a loaded partition (metadata + vectors). Handles local search within a partition.
*   **`src/partition_meta.rs`**: Defines the `PartitionMetadata` and the **State Machine** for partitions (`Ready`, `Splitting`, `Merging`, etc.). Critical for the lock-free split/merge logic.
*   **`src/kmeans.rs`**: Implements the balanced K-means clustering algorithm used to split partitions and assign vectors during tree construction.

### Search Engine
*   **`src/searcher.rs`**: Implements the beam search algorithm that traverses the K-means tree from root to leaves.
*   **`src/search_set.rs`**: A priority queue (heap) for managing search candidates, handling deduplication and error bounds.

### Background Maintenance (Fixups)
*   **`src/fixup/mod.rs`**: Module definition.
*   **`src/fixup/processor.rs`**: Manages the queue of background tasks (splits/merges) and spawns workers.
*   **`src/fixup/worker.rs`**: The worker loop that pulls tasks and executes them.
*   **`src/fixup/split.rs`**: Implementation of the atomic, multi-step partition split protocol.

### Storage & Encoding
*   **`src/store.rs`**: Abstract trait defining the storage interface required by the index.
*   **`src/kvstore.rs`**: The concrete implementation of `Store` using TiKV's distributed KV.
*   **`src/encoding.rs`**: Handles serialization of keys (metadata keys, vector keys) and values (metadata protobufs, raw vector bytes).
*   **`src/childkey.rs`**: abstraction for keys that can point to either another partition (interior node) or a primary row ID (leaf node).
*   **`src/childkey_dedup.rs`**: Utility for efficiently deduplicating visited keys during search.

### Transaction Abstractions
*   **`src/txn.rs`**: Abstract interface for transactions.
*   **`src/kvtxn.rs`**: Implementation of `txn::Txn` wrapping a TiKV transaction.
*   **`src/kv_txn_client.rs`**: Wrapper around the raw `tikv-client` transaction.
*   **`src/kv_client_mock.rs`**: In-memory mock store for unit testing without a running TiKV instance.
*   **`src/store_error.rs`**: Error types mapping TiKV errors to index-specific errors (e.g., `ConditionFailed`).

## Architecture details

### The Partition State Machine
To avoid locking the entire tree during splits, partitions move through a defined state machine:
1.  **Ready**: Normal operation.
2.  **Splitting**: Initializing target sub-partitions.
3.  **DrainingForSplit**: Vectors are being moved to sub-partitions. New inserts are redirected.
4.  **DeletingForSplit**: Partition is empty and waiting for parent pointer updates.

This allows searchers to traverse the tree even while nodes are being split, occasionally seeing duplicate data (handled by `SearchSet` deduplication) but never blocking.

### Vector Storage (ROT)
Vectors are **never** stored in their original form. They are multiplied by a random orthogonal matrix (seeded per index) before storage.
*   **Write**: `Original -> ROT -> Store`
*   **Query**: `Query -> ROT -> Search in Store`

This makes the data look like Gaussian noise, which is ideal for Product Quantization (PQ) compression (planned future work).

## Usage Example

```rust
use std::sync::Arc;
use spfresh::{Index, IndexOptions, DistanceMetric, VectorRef};

// 1. Initialize the Store (wrapping TiKV client)
let store = Arc::new(KvStore::new(client, ...).await?);

// 2. Open the Index
let options = IndexOptions {
    max_partition_size: 100,
    ..Default::default()
};
let index = Index::new(store, 128 /* dims */, DistanceMetric::L2Squared, 42 /* seed */, options).await?;

// 3. Insert
index.insert(&mut ctx, VectorRef::from_f32(&[...]), key_bytes).await?;

// 4. Search
let mut search_set = SearchSet::new();
index.search(&mut ctx, VectorRef::from_f32(&[...]), &mut search_set, search_options).await?;
```

## Testing

Run unit tests using the standard Cargo workflow. Most logic is tested using `MockKvStore` to simulate distributed storage locally.

```bash
# Run all tests in the package
cargo test --package spfresh --lib

# Run a specific test
cargo test --package spfresh --lib -- index::tests::test_growth_root_split
```

## Future Work

1.  **RabitQ**: Currently, vectors are stored as full `f32` arrays. Implementing RabitQ will drastically reduce storage size and improve search throughput.
2.  **Merge Fixups**: The `fixup/split.rs` logic is mature, but partition merging (`fixup/merge.rs` - conceptually) needs full implementation to reclaim space when vectors are deleted.
3.  **Adaptive Search**: Dynamically adjusting the beam size based on data distribution.
