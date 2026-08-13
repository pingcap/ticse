# Packed Export Execution Model

## Overview

`concurrency = N` means that at most `N` shards may execute concurrently.

Each shard occupies one concurrency slot for its complete lifetime:

```text
scan/decode → Arrow → Parquet encode → object write
```

There are no independent scan/write stages, intermediate channels, or write
queues.

## Main Loop

The pipeline owns:

- a queue of pending `ShardScanTask`s;
- one `JoinSet` containing active shard tasks;
- an `IcebergParquetWriter` collecting completed data-file descriptors.

The main loop first fills the `JoinSet` up to `concurrency`, then waits for shard
task results:

| Task result | Meaning | Main-loop action |
| --- | --- | --- |
| `Ok(Some(ExportedShard))` | A non-empty shard was fully exported | Record its descriptor and emit `ShardExported` |
| `Ok(None)` | The shard contained no target rows | Produce no data file |
| `Err` / `JoinError` | The shard failed or panicked | Fail the table export |
| No tasks remain | All shards completed | Publish Iceberg metadata |

After consuming one result, the loop starts another pending shard if a slot is
available.

## Progress Events

The pipeline emits only:

```rust
enum DataFilePipelineEvent {
    ShardExported(ShardExportedEvent),
    TablePublished(PackedExportTablePublishedEvent),
}
```

`ShardExported` is emitted after the shard's object write succeeds. It contains
the file statistics, executor statistics, and scan, encode, and write timings.
Concurrent shards emit this event in completion order.

After every shard completes, the main loop serially writes the manifest,
manifest list, and table metadata, then emits `TablePublished`.

## Shard Task State

```text
Queued
  → Running (slot acquired)
  → Open snapshot
  → Scan and decode the complete shard
  → Build one Arrow RecordBatch
  → Release snapshot, storage, and executor
  → Lower and encode Parquet
  → Release Arrow batches
  → Write Parquet object
  → Return ExportedShard
  → Joined (slot released)
```

An empty shard returns `None` after scanning. Any error terminates the table
export.

This model bounds the number of concurrently live shard pipelines, although it
does not impose a byte-level memory limit on an individual shard.
