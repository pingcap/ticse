# Scheduled online packed backups and DFS GC

Each physical cluster has one dedicated `tikv-worker` node, `tibr`, that runs
scheduled online packs and DFS GC. Apply the following example to `tibr` and
restart it:

```toml
[native-br]
packed-backup-schedule-enabled = true
backup-interval = "10m"

[dfsgc]
interval = "1d"
start-time-safe-interval = "1d"
```

The restart-only `packed-backup-schedule-enabled` switch enables online-pack
scheduling. In this example the same worker takes a lightweight backup for PITR
every 10 minutes and runs DFS GC daily. Set `backup-interval = "0s"` to
disable periodic lightweight backups.

`dfsgc.interval` accepts duration strings such as `"12h"` or `"1d"` and
defaults to `"0s"`, which disables DFS GC. When upgrading a worker configured
with `interval-minutes = 1440`, use `interval = "1d"` before restarting it.
Only `tibr` sets a positive interval. Load-data scale-out uses a separate worker template
with the default interval. Route online packs to `tibr` so they share its
worker-local lock with GC.

The first GC pass runs at the first slot at or after startup, counting from
00:15 UTC on the startup date. After a pass finishes or fails, the thread waits
for the next aligned slot. It skips slots missed during execution. Restart
`tibr` to apply GC configuration.

## Configure

```sh
curl -X PUT 'http://worker:19000/api/v1/x/packed_backup_schedule' \
  -H 'Content-Type: application/json' \
  --data-binary @schedule.json
```

`schedule.json`:

```json
{
  "keyspaces": {
    "tenant-a": {
      "interval_minutes": 1440,
      "start_time": "2026-11-06T18:00:00+08:00"
    },
    "tenant-b": {
      "interval_minutes": 4320,
      "start_time": "2026-11-07T21:00:00+08:00"
    }
  }
}
```

Each keyspace has an independent `start_time` and a positive
integer `interval_minutes`. A schedule may start at any whole minute.
Seconds and fractional seconds must be zero. Subsequent runs advance by the
configured number of minutes.
For example, a seven-minute pack starting at `18:30` runs next at `18:37`
and `18:44`. RFC 3339 fixed offsets keep the cadence constant across daylight-saving
transitions. If a pack is still running when GC is due, GC waits for the shared lock.

`PUT` replaces the whole configuration. Entries with unchanged cadence retain
their next execution time. New entries
or entries with changed cadence start from their supplied `start_time`;
a past start can cause an immediate attempt. Omitted keyspaces are removed.
Requests are limited to 64 MiB, and
keyspace names are preserved literally.

Use `PATCH` on the same endpoint to update only selected schedules:

```sh
curl -X PATCH 'http://worker:19000/api/v1/x/packed_backup_schedule' \
  -H 'Content-Type: application/json' \
  --data-binary '{"keyspaces":{"tenant-a":{"interval_minutes":2880,"start_time":"2026-11-09T18:00:00+08:00"},"tenant-b":null}}'
```

Omitted keyspaces retain their configuration and progress.
A supplied configuration must include both `interval_minutes` and `start_time`;
unchanged cadence retains progress, while cadence changes reset it to the
start time. A null keyspace value removes that schedule. Removing an absent entry is idempotent. `keyspaces`
itself must be an object, not null. All entries are validated before the update,
and the whole patch is persisted under the same mutex as scheduling claims, so
disjoint concurrent patches preserve each other's changes. PATCH returns the
complete state, like PUT and GET. Without existing configuration it starts from
an empty state; even an empty patch creates a persisted empty configuration.
Removing every entry leaves an empty state that GET returns with 200; DELETE
removes the configuration object itself.

```sh
curl 'http://worker:19000/api/v1/x/packed_backup_schedule'
curl -X DELETE 'http://worker:19000/api/v1/x/packed_backup_schedule'
```

`GET` returns `keyspaces`, each entry containing `config` and
`next_run` in UTC. Optional `?keyspace=tenant-a` filters keyspaces by name;
an unknown name returns an empty keyspace map.
No configuration returns 404. `DELETE` is idempotent and returns 204. No cluster
ID query parameter is required. Changes and deletion do not cancel executing
work. Completion advances only schedules whose configuration still matches the
configuration captured when the batch started.

PUT and PATCH return HTTP 200 after DFS confirms the write. DELETE returns
HTTP 204 after DFS confirms deletion or reports that the object is already absent.
A DFS persistence error returns HTTP 500. The change is active on the running
worker and its durability is uncertain. GET shows the running configuration.
Retry the same HTTP request on the designated worker
until it succeeds. Each retry writes or deletes the DFS object even when the
running configuration already matches. A restart before confirmation may
restore the previous configuration.

Execution results are logged rather than stored in schedule state. Query
published backups through the packed-backup catalog below.

## Query online packed backups

`GET /api/v1/x/packed_backups` is an internal API. For routine lookups, omit
`ts` to query the last 24 hours, or set it to the earliest PD TSO you actually
need. A lower bound older than 72 hours triggers a historical DFS scan.

Online packs publish one manifest per keyspace at
`<dfs-prefix>/packed_backup/online/<manual|scheduled>/<keyspace_id>/<backup_ts:020>-<attempt_uuid>.packed.meta`.
The trigger selects the `manual` or `scheduled` directory. The filename contains
the full PD TSO padded to 20 digits and the attempt UUID.

The scheduler starts an independent background scan of the online prefix,
downloading only manifests whose `backup_ts` is within the last 72 hours. Catalog
queries for the recent window also initialize the catalog when needed. A recent
unreadable, malformed, or path-inconsistent manifest fails the scan; queries
report the error rather than returning partial history. The background loader
retries every 30 seconds, and queries retry as well. Old manifests are skipped
before download.
Scan failures do not block backup execution, scheduled GC, or schedule control.
Both manual and scheduled successful packs are immediately added to the in-memory
catalog without waiting for historical IO; a successful scan merges its history
with those live results. Recent queries apply the 72-hour cutoff at read time.
The worker's periodic BR maintenance evicts expired entries even when scheduling
is disabled. The catalog is reconstructed on restart and is not written
into schedule state.

```sh
curl 'http://worker:19000/api/v1/x/packed_backups?keyspace_ids=1,2'
curl 'http://worker:19000/api/v1/x/packed_backups/latest?keyspace_id=1'
```

`keyspace_ids` is a comma-separated list of numeric IDs. Duplicate IDs are
coalesced and unknown IDs return no entries. The single `keyspace_id` filter is
also accepted; if both fields are supplied their union is queried. Omit both to
query all keyspaces. `ts` is a PD TSO, not Unix milliseconds. When omitted, it
defaults to the TSO for 24 hours before the current worker time, with logical
bits set to zero. It selects `backup_ts >= ts`, including equality. When `ts` is
within the rolling 72-hour window and the catalog covers the requested range,
the query uses the cache. Otherwise the worker reads all matching manifests
from DFS. The earliest TSO covered by the cache only moves forward, even if
the worker clock moves back. For a cached backup missing from the scan, the
worker checks that its manifest still exists before including it. Specifying keyspace IDs limits
DFS listing to those keyspace prefixes. Old results are not added to the cache.
Reserve `ts=0` for an intentional full-history backfill. Each such request
reads every matching manifest from DFS, and a scan can continue after the
caller disconnects.
An unreadable or invalid matching manifest, or a DFS listing error, fails a
historical request without returning partial results.

The listing response is `{"data":[...]}` and contains one entry per
`(keyspace_id, backup_ts)`, ordered by numeric keyspace ID and then ascending
`backup_ts`. If several manifests cover the same restore point, the entry
contains one of their paths. There is no pagination, `max_count`, or
`from_prefix` cursor. Each entry contains
`cluster_id`, `keyspace_id`, `keyspace_name`, `backup_ts`, `safe_ts`, `resolved_ts`,
`engine_size`, `keyspace_size`, and `path`. The path can be used directly by
restore-packed or copy-packed requests.

The latest endpoint returns the backup with the greatest `backup_ts` for the
requested `keyspace_id` within the last 72 hours, or 404 if the window contains
no matching backup. If a clock rollback leaves part of that window uncovered
and there is no newer cached entry, the worker scans DFS for that keyspace.
Queries answered from the cache remain available during DFS listing failures.
If retention deletes a manifest, both queries can still return its path until
its `backup_ts` ages out of the 72-hour window or the worker rebuilds the
catalog on restart.

For a historical DFS lookup, supply the keyspace ID and the earliest TSO of
interest. The last entry in `data`, if present, is the newest matching backup
for that keyspace. Coordinate retention with restore or copy if the selected
manifest must remain available throughout the operation.

These queries work independently of the scheduler. Route manual packs and
catalog queries to the designated worker. The recent catalog discovers
manifests published by other processes when it is rebuilt. Historical queries
discover them on every scan.
The configured DFS prefix must have no leading or trailing slash, matching the
namespace restriction for scheduled GC.

### Online pack completion frontier

```sh
curl 'http://worker:19000/api/v1/x/packed_backups/resolved_ts'
# {"resolved_ts":470000000000000000}
```

This endpoint returns a PD-derived TSO usable as an exclusive upper bound for
incremental backup consumption. All acknowledged restore points with
`backup_ts < resolved_ts` are available through the listing API on this worker,
and no online pack with an earlier timestamp is still executing.
It covers both manual requests and scheduled batches, regardless of whether
scheduling is enabled. Equality is outside the guarantee. This response's `resolved_ts` is a
worker completion frontier, distinct from the per-backup metadata field of the
same name.

Online packing requires PD's `GetMinTS` RPC.
Registration, frontier queries, and capture all read the minimum TSO across
PD groups. A failed read fails the request. Affected scheduled keyspaces remain
due for the next tick.
Before starting a batch, the worker registers the greater of the sampled
minimum and the last published frontier as its bound. Registration precedes
the batch's actual `backup_ts` request. PD requests run without holding the
state lock; shared bounds are reference counted. The endpoint advances the
frontier using fresh PD TSOs, bounded by active registrations, and never moves
it backwards when PD responses arrive out of order. The bound is conservative
and may lag the actual backup timestamp during preparation. The blocking pack
operation retains its registration through completion and catalog publication
even if the HTTP task's async waiter is cancelled. PD errors fail the request.

The guard releases its bound automatically when execution exits, including
failure, after any successful results have been added to the catalog. The
frontier does not reconcile failed or timed-out manifest uploads.

Resume from the saved cursor. On first use, initialize `t_0` to the earliest
PD TSO the consumer needs. A consumer that only needs backups from the current
frontier onward can initialize `t_0` from the `resolved_ts` endpoint.

```text
t_N = GET /api/v1/x/packed_backups/resolved_ts -> resolved_ts
rows = GET /api/v1/x/packed_backups?ts=t_(N-1)
process rows where t_(N-1) <= backup_ts < t_N
save t_N as the cursor only after every selected row has been handled
```

Omit both ID filters to consume all keyspaces. The listing may also return rows
at or above `t_N`; defer those rows to later rounds. The next request uses
`ts=t_N`, not `t_N+1`, because the lower bound is inclusive and a batch may
publish multiple keyspaces at the same `backup_ts`. Never use the largest TSO
seen in a listing as the next cursor: another keyspace at that TSO, or an
earlier unfinished batch, may publish later. Reading the listing before the
new frontier would also allow publications between those requests to be skipped.

On either request failing, retain the old cursor and retry. Persist the cursor
after processing. Use `(keyspace_id, backup_ts)` to deduplicate retries after
partial processing or a client crash. An empty interval is valid when the
frontier is unchanged. Always pass the saved cursor explicitly; the omitted
`ts` default of 24 hours is not an incremental checkpoint. This is an
at-least-once consumption protocol; application processing and checkpointing
must provide any stronger delivery guarantees.

The frontier does not guarantee a backup for every scheduled attempt; check
task outcomes separately. A manual task's status may briefly remain `Running`
after its catalog entries are visible, which does not affect this protocol.

The frontier is local to one worker process and is not persisted. Route all
online packs and frontier queries to the designated owner. When replacing it,
stop the old process and prevent its restart before relying on the replacement's
frontier; it cannot track work still executing on another process.

When upgrading from a worker that used the default TSO group, pause pack
submissions, scheduling and consumers, drain in-flight packs, and read the old
worker's final frontier. Resume on the new worker once its minimum-TSO frontier
reaches that value. This keeps new publications at or above saved consumer
cursors.

## Persistence and execution

Scheduling progress contains only the next execution time. It is stored with
configuration in the fixed DFS object
`<dfs-prefix>/packed-backup-schedule/state.json`. Each keyspace
entry has `config` and `next_run`; there are no success or error records.
Updates overwrite this object; there is no etcd pointer, cluster ID path
component, or allocated snapshot ID. The DFS prefix identifies the scheduler's
storage namespace and must be dedicated to this cluster.
Scheduled GC requires this prefix to have no leading or trailing `/`; otherwise
the pass fails before removals because manifest publication and DFS listing use
different paths. Do not trim an existing deployment's prefix without migrating
its objects: canonical data-file keys preserve that prefix.
The worker loads this object once on the first scheduler tick or HTTP request.
Failed initialization is retried; after successful initialization even an absent
schedule is cached. HTTP handlers and ticks share the cached state under one
mutex. Validated configuration changes take effect in memory before the DFS
operation. Only an advance of `next_run` sets the memory-only `changed` flag.
A failed PUT or PATCH preserves its previous value. Tick-end persistence skips
unchanged progress. A successful write clears the flag. A failed tick write is
logged and leaves both memory progress and the flag intact. The next tick
claims from the current in-memory times and retries saving the latest state,
even if no further times change. Loading, successfully saving configuration,
or successfully deleting state leaves no pending tick write.
A restart restores the last successfully saved times and can repeat an execution
whose progress was not saved. Change schedules through the HTTP API; direct DFS
edits require a restart. The state object must not expire. Execution logs identify
keyspaces and batch start times; scheduled packs do not register manual API tasks
or allocate task IDs.

The worker polls about every 30 seconds after the previous tick finishes. It
processes due keyspaces in name order, in sequential groups of up to 1,000.
Each group gets its own attempt budget and shares one PD snapshot timestamp.
Each tick selects keyspaces whose `next_run` was due at tick start according
to the worker's clock. The snapshot timestamp can precede the scheduled slot.
Online packing does not create a lightweight backup, flush WAL, or replay WAL. Each keyspace publishes an independent packed manifest.
Rewriting completes during packing, and the manifest enumerates both existing
and new canonical cluster files. The backup remains dependent on those files;
an independent manifest does not imply an independent copy of all data.
Preparation, capture, restore/merge validation, materialization, and publication
errors are isolated to the affected keyspace. Other keyspaces continue, sharing
Store capture requests and the batch timestamp. Published manifests remain
successful even if a later keyspace fails. Common setup failures, such as an
unavailable timestamp service, can fail the current group. Later groups still run.
Each tick waits for its online-pack groups before the next
tick can run. Scheduling uses only the current `next_run` values; there are no
in-flight claim IDs or completion queues.

Online-pack dispatch leaves `next_run` unchanged. Once results return,
successful keyspaces advance to the first aligned slot after their batch
started, coalescing slots through that trigger time. If the next
slot is already overdue at completion, the next tick starts another backup.
Failed keyspaces retain their due time, so the next tick retries them
with a fresh timestamp. A state-write failure does not change these in-memory
times.

Manual online-pack task completion returns one tagged result per input name:
`{"status":"succeeded","keyspace_name":"tenant-a","backup":{...}}` or
`{"status":"failed","keyspace_name":"tenant-b","error":"..."}`.
Partial failures finish the task with this result array; common setup errors
still fail the task. Offline pack responses are unchanged.

Online packs and scheduled DFS GC share a worker-local read/write lock, also
used by manually submitted online packs on that worker. Packs hold shared read
guards and may run concurrently; GC holds an exclusive write guard and waits
for all active packs. Once GC is queued, later packs wait until it completes.
The blocking operation owns the guard until completion, even if its async
caller is cancelled. Route all online packs to this worker and exclude external
GC commands while it runs;
there is no cross-process coordination.

Scheduled GC invokes the same `dfs_gc::run_gc` implementation as
`cse-ctl dfsgc`, with a separate cleanup policy: 50 concurrent requests,
no permanent deletion, and a configurable last-modified protection window
defaulting to one day. `dfsgc.start-time-safe-interval` accepts duration strings
such as `"1d"`, `"12h"`, or `"2d"`, with a minimum of `"30m"`. Objects whose
`last_modified` is at or after the actual GC start time minus this window are
skipped, including the exact boundary. This duration is independent of the
GC interval and backup retention.

The data-file whitelist is SST, transaction chunks, schema, columnar, blob,
vector index, and both packed and dedicated FTS files. Encryption dictionaries
are excluded because Store inventories do not enumerate their references.
Manifests and scheduler metadata are not swept. CLI defaults remain SST-only
with a one-hour window.

Only scheduled GC enables packed-manifest reference protection; `cse-ctl dfsgc`
keeps its original Store-only reference collection and does not read manifests.
It saves resumable listing progress under the worker's native-BR data directory.
Before removing files it collects live Store references and canonical file
references from published manifests under `packed_backup/online/`. GC and the
read-only verifier download up to 16 manifests concurrently within each listing
page and process them as reads finish. A manifest read/parse failure
aborts the pass before removals. Store inventory HTTP requests share a 30-second
deadline covering connection, response headers, and the complete response body;
the blocking collection wait is also bounded. Timeout aborts the pass before
removals and releases GC exclusion so waiting packs can proceed.
This is a Store-inventory deadline, not a total GC deadline: PD lookup, manifest
scanning, object listing, and removal can take longer. Failed removal batches
drain their submitted requests before returning and releasing the write guard;
some eligible files may already have been removed. Referenced files
remain protected until their manifests are removed by the backup owner.

### Lightweight backups and S3 lifecycle retention

Periodic and on-demand lightweight backups, offline packs under
`packed_backup/native/`, and unpacked backups under `packed_backup/exotic/`
rely on S3 lifecycle retention. Scheduled GC can mark an old canonical file
when only these backups reference it. The lifecycle window must cover the
period during which PITR, offline restore, or unpacked restore may need it.

An offline pack can reuse an SST at its original key. Publishing its manifest
preserves the SST's modification time and any existing deletion tag. A live
Store reference or a published online pack independently protects the same SST.

### GC review decisions

| Case | Expected behavior and rationale |
| --- | --- |
| An unpack is copying files to newly allocated destination keys | The default one-day modification-time window protects new copies. After that window, files referenced only by the unpacked manifest follow lifecycle retention. |
| A published online manifest is zero bytes | The empty protobuf contributes no references. Files past the age window remain eligible for marking if no Store or other manifest needs them. Abandoning a damaged backup is acceptable. A DFS read error or a protobuf decoding error still aborts the pass. |
| An Azure Cool or S3 Standard-IA object has no deletion tag | Both tiers map to the existing GC classification for removed files. An unreferenced object in that class does not need another tag for GC. Actual expiration depends on the configured lifecycle rules. |
| An offline pack overlaps scheduled GC | The source lightweight backup and reused files follow the lifecycle retention policy above. The offline pack does not acquire the online-pack lock. |

## Verify referenced files for deletion markers

`GET /api/v1/x/dfs_gc/verify` checks whether existing DFS objects are both
referenced and marked for deletion. It is read-only: it does not remove files,
clear deletion markers, update scheduling progress, or apply the GC age window.
Run it against the designated scheduling worker after GC, including while the
source workload continues writing:

```sh
docker compose exec -T tikv-worker \
  curl --fail-with-body -sS --noproxy '*' \
  --connect-timeout 3 --max-time 1800 \
  http://127.0.0.1:19000/api/v1/x/dfs_gc/verify
```

The worker reads fresh Store inventories and all published `.packed.meta`
manifests under `packed_backup/online/`, including backups older than 72 hours.
It uses the same Store collection deadline and canonical file references as
scheduled GC. Each online manifest contributes references in the worker's DFS
namespace and bucket. The verifier then checks the deletion marker of every
existing canonical referenced file, including recently modified files and all
reported data-file types. Tag reads have concurrency 50.

Example of a completed scan that found an error:

```json
{
  "passed": false,
  "cluster_referenced_files": 2,
  "packed_backup_referenced_files": 2,
  "checked_files": 3,
  "delete_tagged_files": [
    {
      "file_id": 123,
      "file_type": "sst",
      "path": "<bucket>/<canonical-file-key>",
      "referenced_by_cluster": true,
      "referenced_by_packed_backup": true
    }
  ]
}
```

The two reference counts are unique file IDs and may overlap. `checked_files`
counts existing referenced objects whose deletion markers were successfully
read. `delete_tagged_files` is sorted by path and identifies which reference
sets contain each offending file. A healthy scan returns `passed=true` and an
empty array. HTTP 200 means the scan completed; automation must also check
`passed`. Store inventory, manifest, DFS listing, or deletion-marker read errors
return HTTP 500 instead of a partial success. Other HTTP methods return 405.

The scan takes the same exclusive worker lock as scheduled GC, waiting for
earlier pack/GC operations and delaying new ones until it finishes. Blocking
work retains the lock even if the HTTP caller disconnects. It does not require
an enabled scheduler or configured schedules. This exclusion is local to the
worker; external GC or manifest changes must be coordinated separately.

This verifies the observed reference/tag state. It does not check missing
objects or file contents, and it does not replace restoring backups and checking
their data. Source Store writes remain enabled during the scan.

## Operations

Use PATCH for routine maintenance. Omit entries to retain their progress, set a
named keyspace to null to stop its backups.
Use PUT only when replacing the entire configuration. Neither update nor DELETE
cancels claimed work, including tasks waiting for the pack/GC lock.

Before a change, save GET output for comparison. Extract each entry's `config`
to form a PUT or PATCH body; GET output itself is not a valid update request.
The API does not accept `next_run`, so restoring old configuration cannot restore
old progress and may immediately attempt an overdue changed schedule.

| Situation | Operator action |
| --- | --- |
| A scheduled keyspace fails | Inspect the worker logs. It remains due and retries on the next tick; successful keyspaces keep their advanced cadence. |
| Store inventory times out | Check Store status endpoints, TLS, and connectivity from the owner. The pass aborts before deletion; fix the cause and wait for the next occurrence. |
| GC rejects a boundary slash in the DFS prefix | Set `dfsgc.interval = "0s"` and restart the worker while planning object migration. Do not trim the live prefix or substitute the CLI's Store-only GC. |
| A manifest cannot be read or parsed | Repair access or restore trusted metadata before retrying. Removing metadata also removes its reference protection. |
| The owner is replaced | Stop the old owner and prevent its restart, retain the same DFS state object and cluster settings, start the replacement, and route schedule and manual pack traffic to it. GET verifies recovered progress; inspect uncertain attempts before retrying. |

Catalog expiration removes only memory entries. Manage manifest retention
separately: remove a manifest only after confirming no retention, restore, or
copy operation needs it. Never delete its shared data files directly. Keep DFS
lifecycle rules from expiring retained manifests, their referenced files, or the
scheduler state object. There is no automatic backup deletion or immediate-GC
endpoint in this API.
