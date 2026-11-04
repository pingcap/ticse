# LDW KV count integrity and statistics

Each LDW task fixes its verification and statistics modes at creation. Newly
created tasks use integrity version **2** and statistics version **1**, including
tasks created by clients that send no new parameters. Recovery never promotes
an existing task's mode.

| Integrity version | Completion requirements |
| --- | --- |
| 0 (including an absent checkpoint field) | Existing legacy completion behavior. |
| 1 | Independent final merge output equals SST metadata and successfully ingested KV counts; all planned builders exist and have committed ingestion. |
| 2 | Version 1 checks, frozen input, complete statistics version 1, received KVs equal both original L0 metadata counts and final output plus actual sort/build deduplication counts. |

Statistics version 0 means counts are unknown. Version 1 records received and
deduplication counts; statistics-only legacy tasks can have integrity version 0.
Unsupported versions and integrity version 2 without statistics version 1 fail
the task. Existing integrity version 1 tasks do not require new input statistics.

## Query

Request committed statistics with:

```text
GET /load_data?cluster_id=<cluster>&task_id=<task>&kv_statistics=true
```

The response is a JSON object with these fields:

| Field | Meaning |
| --- | --- |
| `task-id` | The task owning this checkpoint. |
| `version` | This task's persisted statistics version. |
| `integrity-check-version` | This task's persisted completion verification version. |
| `supported-integrity-check-version` | Highest integrity version supported by this server (2). This does not upgrade the task. |
| `senders` | Map keyed by decimal `writer_id`. Each value contains `received-kvs` and `flushed-chunk-id` from the same committed checkpoint. |
| `sort-dropped-kvs` | Receiver worker ID to actual L0-to-L1 deduplication count. |
| `build-dropped-kvs` | Planned builder ID to actual final-merge deduplication count. |
| `receiving-frozen` | The committed phase no longer accepts new chunks. |
| `integrity-verified` | The committed completed checkpoint passes the task's applicable nonlegacy verification. Version 1 success guarantees its own checks; clients requiring full checks must also require version 2. |

Counts of `0` are known zeros. `null` counts are unknown or not yet committed.
Absent senders have no committed record; clients must not infer that an expected
nonempty sender is empty. An empty task has no senders or builders and known
zero sort counts for its planned receivers. Builders beyond the actual build
plan do not acquire fabricated records.

The ordinary GET progress response stays unchanged. Statistics responses reuse
the endpoint's cluster validation, authentication, missing-task 404 and worker
scaler 302/Location behavior. Statistics queries require `task_id` (400 if
absent). An unavailable initial committed checkpoint returns 500. An older
server may ignore the query parameter and return ordinary progress; a client
requiring version 2 must reject missing capability or task-version fields.

## Freeze, retries and completion

The dispatcher orders input routing before build. FIFO barriers drain previously
routed chunks, memory buffers and outstanding L0 writes. Only then does it
commit the frozen boundary and start sorting/building. Queries during this
process see the previous committed account. After freezing, PUTs for new
nonempty chunks return HTTP 409 with the existing watermark, a nonempty `error`
and `rejected-after-freeze=true`; they do not cancel an otherwise valid task.
This HTTP failure prevents older clients that ignore errors when `finished` is
true from reporting a successful upload. Retransmissions at or below the committed
watermark and empty probes return that watermark without changing counts.
Flush requests return the frozen committed account. Other PUT/flush response
envelopes remain in use, so clients must also inspect `error` on HTTP 200 responses.

Deduplication counts come from records actually skipped by merge iterators.
Committed outputs and counts are reused on retry; uncommitted work is recomputed
after recovery. Completion and recovery of a completed checkpoint enforce the
applicable checks. Success is published only after the completion checkpoint
commits. Failed checkpoint writes do not replace the statistics query snapshot.

Received totals include all accepted attempts. The later TiDB change separately
controls encoded-vs-received verification per successful sender and compares its
last chunk with the committed watermark. CSE's default internal verification
does not depend on that TiDB feature. Ingested counts come from successfully
ingested SST metadata, without a TiKV readback or content checksum.
