# Write Path and Flush Pipeline

This document details how raft-applied writes are inserted into memtables,
when memtables switch, and how flush produces deterministic ChangeSets.

## 1. WriteBatch Semantics

`WriteBatch` groups per-CF updates plus a property map:

- Each CF has a `memtable::WriteBatch` storing encoded entries.
- Managed CFs (WRITE/EXTRA) require non-zero versions.
- LOCK_CF uses version 0 and is rewritten to SnapVersion during persistence.
- Properties are used to drive background work (delete prefixes, compaction
  requests, txn-file refs, etc).

See `components/kvengine/src/write.rs` and `components/kvengine/src/shard.rs`.

## 2. Write Apply Flow

Write path is executed after raft commit:

1. Resolve shard and current `ShardData`.
2. Apply per-CF writes into the writable memtable (CfTable).
3. Merge and update shard properties (for example, TXN_FILE_REF).
4. Update `write_sequence` and memtable stats.
5. Decide whether to switch memtable.

Important behaviors:

- Duplicate properties are tolerated but still execute deterministic
  side-effects (e.g. memtable switch).
- TXN_FILE_REF is merged both into shard properties and into live lock txn
  files in ShardData.

## 3. Memtable Structure and Switching

`CfTable` stores data for all CFs in a single shared arena:

- Each CF is backed by a SkipList (see `memtable/`).
- Shared arena reduces allocation overhead.
- `snap_ver` is attached when the memtable becomes immutable.

Memtable switching triggers:

- Size exceeds `Options::max_mem_table_size`.
- Property-driven forced switch (delete prefix overlap, split/merge).
- Explicit forced switch during split/merge to isolate old data.

Switch behavior:

- Current writable memtable becomes immutable.
- New empty writable memtable is pushed to the front of the list.
- Immutable memtable is queued for flush.

See `components/kvengine/src/write.rs` and `table/memtable/cftable.rs`.

## 4. Flush Worker and Flush Tasks

Flush is off the apply path and executed by a background worker. It uses a
Tokio runtime and tags IO type as `IoType::Flush`.

Flush tasks are created in two forms:

- Normal flush: one immutable memtable -> L0 tables.
- Initial flush: used by split/merge to build a self-contained shard snapshot.

Flush output is packaged as a ChangeSet (L0Create entries plus properties).

See `components/kvengine/src/flush.rs`.

## 5. L0 Creation and Properties

During flush:

- Memtable `snap_version` is written into L0 metadata.
- L0 creation can be split into multiple files if `flush_split_l0` is enabled.
- Only properties that must be persisted are included in the flush ChangeSet.
- TXN_FILE_REF is filtered to drop finished txn files before persistence.

Properties that are skipped or filtered are chosen to preserve deterministic
behavior and avoid unnecessary persistence overhead.

## 6. Initial Flush Semantics

Initial flush is used for split/merge and produces a clean shard snapshot:

- Sets shard range bounds and base_version.
- Ensures shard owns its L0 files (no shared parent state).
- Carries columnar table ids and schema metadata when needed.

Initial flush ChangeSet is critical for re-establishing shard independence.

## 7. Apply-Time Consistency Checks

When a flush ChangeSet is applied:

- The last memtable SnapVersion must match the L0 SnapVersion.
- Mismatch is treated as fatal to prevent silent divergence.
- Flushed memtable is freed asynchronously after apply.

These checks ensure that background flush cannot reorder or skip memtables.
