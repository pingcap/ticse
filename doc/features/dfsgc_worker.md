# Standalone DFS GC worker

`dfsgc-worker` reclaims ordinary row SST objects in one CSE DFS namespace. It is
a separate executable built by the `cse-ctl` package and included in the CSE
image as `/dfsgc-worker`.

The worker reuses `/kvengine/files` on every TiKV store discovered through PD.
That endpoint includes applied files, persisted shard metadata, pending apply
files, blacklist entries, active PITR baselines and dependencies, and external
files in the committed Raft tail awaiting export. The response must advertise
`x-cse-dfs-gc-roots: 1`; a mixed-version cluster cannot complete a GC round.

Retained committed-log backup manifests protect both embedded baseline SSTs
and explicit ingest dependencies. Packed backups protect their exact bucket
and object keys; unpacked backups protect rewritten shard snapshots. Every
existing manifest is retained. Backup expiration remains the backup owner's
responsibility. Parsed manifests are cached using their key, ETag, modification
time and size.

## Run

Build with `cargo build -p cse-ctl --bin dfsgc-worker`, or the normal release
build. Use a dedicated configuration file:

```toml
data-dir = "/var/lib/dfsgc-worker"
round-interval = "1h"
zero-ref-grace = "72h"
min-object-age = "1h"
round-timeout = "30m"
concurrency = 16

[pd]
endpoints = ["pd:2379"]

[security]
# ca-path = "/etc/tls/ca.crt"
# cert-path = "/etc/tls/tls.crt"
# key-path = "/etc/tls/tls.key"

[dfs]
prefix = "your-cluster-prefix"
s3-bucket = "your-bucket"
s3-region = "us-west-2"
```

Use the same DFS credentials and TLS environment configuration as CSE. The
bucket and cluster prefix must be explicit. Do not share a prefix among
independent clusters.

```sh
# Audit one complete round. No object deletion occurs.
dfsgc-worker --config /etc/dfsgc.toml --once

# Continuously calculate candidates, without deleting.
dfsgc-worker --config /etc/dfsgc.toml

# Enable permanent reclamation after reviewing candidate records.
dfsgc-worker --config /etc/dfsgc.toml --delete
```

## Grace period and ownership

The worker deliberately does not discover Cop, remote compaction, or background
job workers, and does not impose new task deadlines. The default and minimum
zero-reference grace is three days. This is an operational assumption: ordinary
reads, delayed compaction results, and restore/pack/copy/unpack work must finish
within that period after their source files lose all durable roots. Increase
the grace to cover the longest supported task and delivery delay. An indefinitely
stalled task is not protected merely because its process still exists.

Persistent references do not expire under this assumption: current shard data,
pending committed work, PITR export state, and retained backup manifests remain
roots for as long as their owners reference them.

Run one worker per namespace. Its data directory must be persistent and shared
across replacement instances; an exclusive file lock prevents concurrent
processes using the same directory. Distinct data directories do not provide
distributed leader election. Losing the candidate file starts a full new grace
period. A malformed state file or namespace mismatch stops the worker.

## Round and deletion semantics

Each non-overlapping round collects every store, reads retained manifests, and
completes the entire object listing before it updates candidate history. Store
collection must finish within 30 seconds, and PD store membership is checked
again after listing. Missing stores, an old endpoint, malformed metadata,
incomplete pagination, or listing errors prevent history advancement and
deletion.

Only canonical `<prefix>/<hash>/<16-hex-id>.sst` keys are candidates. Objects
younger than `min-object-age` are ignored. An absent object must appear in at
least two complete rounds, separated by at least `round-interval`, and remain
unreferenced for `zero-ref-grace`. Becoming referenced again, disappearing from
the listing, or changing ETag/modification time/size restarts its history.
Failed rounds do not advance the history. There are no catch-up rounds after
downtime.

The entire candidate file is atomically persisted and synchronized before any
delete request. A crash after this point still requires fresh roots and another
complete round before retrying deletion. Delete failures remain candidates;
HTTP precondition failures retain the changed object. Each round logs scanned,
referenced, candidate, eligible, deleted and failed counts. Candidate identities
and first-observed times are available in `data-dir/candidates.json`.

Deletion currently requires AWS S3's conditional `DeleteObject` with `If-Match`.
Unsupported providers fail closed; there is no unconditional-delete fallback.
The ETag protects against content replacement, not resurrection of identical
content. Published SST identities must remain immutable; an old file cannot be
made live again merely by copying or retagging the same key. Disable the old
DFS GC deletion loop and ensure bucket lifecycle rules cannot delete these SSTs
before the new collector's grace and root checks.

Legacy lightweight backup manifests currently block the round: their physical
WAL can reference SSTs outside the new PITR manifest format. Keep the existing
retention policy until those restore points have expired normally; the worker
does not delete them or infer that they are expired. Archived packages, WAL,
Raft segments, blobs, columnar files and vector/FTS files are outside this SST
reclamation scope.
