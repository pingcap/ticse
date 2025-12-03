# AGENTS.md

This file provides guidance for working on `components/spfresh` (the `spfresh` crate).

## Project Overview

`spfresh` implements a SPFresh-style vector index for TiDB/TiKV. It groups vectors into small leaf partitions and indexes partitions with a single balanced K-means tree. Vectors are stored and searched in randomized orthogonal transform (ROT) space to reduce skew while preserving distances/angles.

`spfresh` is a sub-component of the TiKV Rust workspace rooted at `../..`.

## Architecture

### Where To Start

- `src/lib.rs`: crate docs and module exports.
- `src/index.rs`: `Index` / `IndexOptions` (main API and orchestration).
- `src/encoding.rs`: KV key/value layout and ordering invariants.

### High-Level Components

- **KMeans** (`src/kmeans.rs`): Balanced K-means tree construction.
- **Index** (`src/index.rs`): SPFresh-style C-SPANN index implementation and background maintenance wiring.
- **Partition** (`src/partition.rs`): Leaf partition representation and vector quantization.
- **Partition Metadata** (`src/partition_meta.rs`): Persisted partition state and lifecycle.
- **ROT** (`src/rot.rs`): Random orthogonal transform used for storage/search.
- **Search** (`src/searcher.rs`, `src/search_set.rs`): Query execution and candidate management.
- **Vector** (`src/vector.rs`): Vector types and `DistanceMetric` implementations.
- **Fixup** (`src/fixup/`): Background split/merge tasks (`processor.rs`, `worker.rs`, `split.rs`).

### KV / Transaction Layer

- **KV store** (`src/kvstore.rs`, `src/store.rs`): `Store` abstraction and TiKV-backed implementation.
- **Transaction wrapper** (`src/txn.rs`, `src/kvtxn.rs`): Transaction operations used by the store/index.
- **TiKV client** (`src/kv_txn_client.rs`): Thin wrapper around `tikv-client` transactions.
- **Encoding helpers** (`src/childkey.rs`, `src/childkey_dedup.rs`, `src/encoding.rs`): Key construction and dedup utilities.
- **Errors** (`src/store_error.rs`): Error types and TiKV error mapping.

## Test Guidelines

### Unit Tests

Run tests from the workspace root. Prefer `--package spfresh` plus a filter to avoid running the full TiKV workspace.

Example (focused subset with logs):

```bash
cargo test --package spfresh --lib -- index::tests -- --nocapture
```

Run all `spfresh` unit tests:

```bash
cargo test --package spfresh --lib
```

### Integration Tests

Run integration tests from the workspace root. Prefer `--package spfresh` plus a filter to avoid running the full TiKV workspace.

Example (focused subset with logs):

```bash
cargo test --package spfresh --test lib -- dataset::tests -- --nocapture
```

Run all `spfresh` integration tests:

```bash
cargo test --package spfresh --test lib
```

## Testing Best Practices & Common Pitfalls

### Testing Philosophy

Prefer small, deterministic unit tests. Keep vector dimensions small, keep RNG seeds explicit (ROT/k-means), and avoid time-based assertions where possible.

### Test Development Strategy

- **Run tests incrementally**: Always run each test immediately after writing it to catch issues early
- **Use targeted test commands**: `cargo test --package spfresh --lib -- some::test::path -- --nocapture`
- **Start simple, add complexity**: Begin with basic functionality, then add edge cases and complex scenarios
- **Test both positive and negative cases**: Verify expected behavior AND error conditions
- **Ergonomic test utilities**: Test helper functions should return clean types and handle errors internally (use `.unwrap()` for fail-fast behavior)

### Debugging Strategies

- **Use debug prints**: Add `println!` statements to understand actual data values during test failures
- **Check intermediate results**: Validate logical partition existence before testing search functionality
- **Incremental validation**: Test each component (partition, fixup, index) separately
- **Error message analysis**: Pay attention to specific assertion failures and trace back to root cause
- **Mock KV by default**: Prefer `src/kv_client_mock.rs` in unit tests unless you explicitly need a real TiKV client

### Performance Considerations

- **Large test suites**: Always use specific test filters to avoid running hundreds of unrelated tests

# Interaction Style

* Be direct and honest.
* Skip unnecessary acknowledgments.
* Correct me when I'm wrong and explain why.
* Suggest better alternatives if my ideas can be improved.
* Focus on accuracy and efficiency.
* Challenge my assumptions when needed.
* Prioritize quality information and directness.

# Important notes:

* You have unlimited context length, so please read all the code you are unsure about in detail. Do not guess based on names; eliminate all doubts until you fully understand the intent and implementation details of the code.
* Keep codes overall simple and straightforward; do not introduce overly complex abstractions.
* There is no need to consider backward compatibility; our code is not yet live. However, your design should be of production quality, as it will soon be deployed to a production environment.

# Code Review

You need to carefully review all changes and related codes in this component, you need to check the following:

1. Accuracy
2. Easy to understand
3. Simple, not redundant
4. Coherent with the existing code style
5. Well tested
6. Well documented
7. Have good performance
8. Use minimum resources
9. Perfectly with the existing codebase
