# Packed Export Execution Model

`concurrency = N` means at most `N` complete shard pipelines run concurrently:

```text
open shard → scan/decode bounded batch → lower → Iceberg Parquet write → repeat → close
```

The pipeline owns one pending-shard queue and one `JoinSet`; there are no
independent scan/write stages or intermediate batch channels.

## Main loop events

| Shard task result | Main-loop action |
| --- | --- |
| `ExportedShard` | Collect zero or more rolling-writer data-file descriptors and emit `ShardExported` |
| Error or panic | Fail the table export |
| No tasks remain | Commit all descriptors with an Iceberg fast-append transaction and emit `TablePublished` |

`ShardExported` reports the shard ID, emitted file count, rows, bytes, executor
statistics, scan/decode time, and combined Parquet/write time. Events follow
completion order, not shard order.

An empty shard still returns `ExportedShard`, but its descriptor list and file
statistics are empty. An empty table is published as a valid Iceberg table with
no synthetic Parquet file and no snapshot.

## Shard task state

```text
Queued
  → Running (slot acquired)
  → Open snapshot and executor
  → Pull one bounded Arrow batch
  → Lower and await official Iceberg writer
  → Release batch and pull the next batch
  → Close rolling writer
  → Return descriptors and progress event
  → Joined (slot released)
```

The snapshot and executor live for the shard task, while each Arrow batch is
bounded and consumed before the next scan. Multipart writes also apply natural
backpressure because each uploaded part is awaited before more encoded output
is accepted.
