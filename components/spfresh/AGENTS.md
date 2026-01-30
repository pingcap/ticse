# SPFresh Agent Guide

This file gives component-local instructions for contributors and coding agents working in `components/spfresh` (crate `spfresh`).

## Read Order

Before making changes, read:

1. `components/spfresh/MAINTAINER_GUIDE.md`
2. `components/spfresh/src/lib.rs`
3. `components/spfresh/src/index.rs`
4. `components/spfresh/src/partition_meta.rs`
5. `components/spfresh/src/encoding.rs`
6. `components/spfresh/src/fixup/split.rs`
7. `components/spfresh/src/kvtxn.rs`

## What This Component Owns

- SPFresh-style distributed vector index on TiKV transactions.
- K-means tree search/update paths (`index.rs`, `searcher.rs`, `search_set.rs`).
- Background fixup scheduling and execution (`fixup/`).
- TiKV storage and transaction integration (`kvstore.rs`, `kvtxn.rs`, `kv_txn_client.rs`).
- Process-local index lifecycle manager (`index_manager.rs`).

## Critical Invariants

- `PartitionMetaItem::State` is the authoritative partition record and the CAS/lock key for split/merge state transitions.
- Partition metadata is split into three keys by design:
  - `State`: level + state machine details.
  - `Centroid`: immutable centroid blob.
  - `Hints`: mutable `(data_version, count_hint)`.
- `Hints.data_version` is the cache-invalidation/version signal:
  - it is set to the transaction start timestamp version when writing hints,
  - it is bumped on vector mutations **and** on state transitions (e.g. `KvStore::try_update_partition_metadata` writes `Hints` with a delta of `0`).
- Persisted vectors are in ROT space. Do not write original-space vectors into partition KV values.
- Temporary duplicates across partitions are expected during split fixups; search correctness relies on `SearchSet` de-dup by `ChildKey`.
- Split fixups are implemented and idempotent. Merge fixups can be queued but are currently not executed (`FixupType::Merge` returns `NotImplemented` in `fixup/worker.rs`).
- Root partition metadata is created lazily on write/locking paths (`for_update=true`). Be careful when adding new read-only flows that assume root always exists.
- `Txn::add_to_partitions_batch` must remain all-or-retry:
  - deterministic metadata lock ordering,
  - no partial vector writes when returning `Retry`.
- Do not confuse similar APIs:
  - `Txn::add_to_partition` overwrites if the key exists (and updates hints best-effort).
  - `Store::try_add_to_partition` is idempotent and skips existing keys (used heavily by split/fixup code).
- Split safety valve: in `DrainingForSplit`, never clear the source partition unless both targets exist and are in the expected `Updating` state; otherwise the split must abort to avoid data loss.
- `SearchSet::max_results` defaults to `0`; callers must set it before popping results.

## Change Guidelines

- Keep changes localized and preserve existing state-machine and transaction patterns.
- If you add a partition state or metadata item, update all related encode/decode/display/matching logic and tests.
- When mutating partition contents, keep cache invalidation behavior correct for both transaction-local and process-local caches.
- Do not bypass `ConditionFailed` control flow used by concurrency/state-transition retry logic.
- If you change invariants or storage/state-machine behavior, update `MAINTAINER_GUIDE.md` in the same patch.

## Test Commands (Workspace Root)

Use focused runs; do not run the full workspace test suite.

- `cargo test --package spfresh --lib`
- `cargo test --package spfresh --lib -- index::tests -- --nocapture`
- `cargo test --package spfresh --test lib -- bulk_load:: -- --nocapture`
- `cargo test --package spfresh --test lib -- ddt::datadriven_action_tests -- --nocapture`
- `cargo test --package spfresh --test lib -- ddt::datadriven_recall_tests -- --nocapture`
- `cargo test --package spfresh --test rot_distance -- --nocapture`

To rewrite DDT golden output:

- `SPFRESH_DDT_UPDATE=1 cargo test --package spfresh --test lib -- ddt::datadriven_action_tests`

## Practical Notes

- Deterministic mode (`is_deterministic=true`) requires `max_workers=1`.
- Do not run multiple `cargo` commands concurrently in this repository.
- For panic/debug logs, `LOG_FILE=/tmp/test.log` is useful.
