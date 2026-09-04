# Cloud Server Meta Pack Startup Acceleration

## Summary

Cloud server should reuse kvengine's existing meta pack to avoid rereading SST
footer, properties, and IA segment metadata while `Engine::open` reconstructs
shards. The pack remains a local, best-effort cache. Raft and shard metadata
remain authoritative, and every miss or unusable entry follows the existing
local/DFS preparation path.

The implementation does not change the MetaPack record format or add a remote
artifact. It mirrors the proven `MergedEngine` lifecycle: open a `MetaPacker`,
inject its reader and scheduler into `RecoverHandler` before `Engine::open`,
start the writer after the engine opens, and stop it before closing kvengine.

## Goals

- Reduce warm-restart metadata I/O during cloud-server engine recovery.
- Keep startup correct when the pack is disabled, absent, incomplete, stale,
  corrupt, incompatible, or unavailable.
- Reuse the existing pack format, reader, scheduler, compaction, and repair
  behavior.
- Keep ownership and shutdown ordering explicit in `TikvServer`.

## Non-goals

- Making the pack authoritative or required for startup.
- Publishing or sharing a pack through DFS or between stores.
- Changing the on-disk format or its repair policy.
- Optimizing L0 tables or completing the Local/AutoIA open-path TODOs in the
  same change.
- Claiming a fixed startup improvement before measurement.

## Current behavior

`TinyMeta` stores an SST's footer and properties plus optional IA segment
offsets, keyed by file ID
(`components/kvengine/src/table/tiny_meta.rs`). During SST apply,
`try_pack_sstable_meta` submits new records through a bounded, best-effort
`MetaPackScheduler` (`components/kvengine/src/apply.rs`).

At startup, `prepare_files` looks up a record for every referenced file and
passes the typed result into `ChangeSet::add_file`
(`components/kvengine/src/prepare.rs:494`,
`components/kvengine/src/apply.rs:124`). Consumption differs by file mode:

| Path | Open-phase use | Later table construction |
|---|---|---|
| IA Ln SST | File size and segment offsets | Footer and properties |
| Local Ln SST | None | Footer and properties |
| AutoIA Ln SST | None; existing classification and metadata I/O remain | Footer and properties |
| L0 SST | None | None |

The Local and AutoIA open-path TODOs remain outside this change. In particular,
the pack must not be credited with avoiding their open-phase metadata I/O.

Replication worker already wires this cache through `MergedEngine`: it creates
the packer, calls `RecoverHandler::set_meta_pack` before `Engine::open`, starts
the worker afterward, and stops it before engine teardown
(`components/merged_engine/src/lib.rs`). Cloud server currently constructs the
same `RecoverHandler` without a pack in `TikvServer::init_raw_engines`
(`components/cloud_server/src/tikv_server.rs`).

## Design

### Configuration and path

Add `meta_pack: MetaPackConfig` to `kvengine::Config`, exposed as
`[kvengine.meta-pack]`. Reuse the existing tuning fields and defaults, but
change `MetaPackConfig::default().enabled` to `false`. Both an absent table and
a partial table containing only tuning fields remain disabled unless
`enabled = true` is explicit. Mark it non-online-configurable because changing
it requires rebuilding the reader/scheduler/worker lifecycle.

Keep the standard `MetaPackConfig` deserialization visible to `serde_ignored`:
an unknown key below
`kvengine.meta-pack` must still be rejected by `tikv-server --config-check`.
Mark the field `#[online_config(skip)]`.

Add three shared safety limits to `MetaPackConfig`:

| Field | Default | Purpose |
|---|---:|---|
| `max-pack-size` | `256MiB` | Maximum bytes parsed, appended, or compacted |
| `max-live-metas` | `1_000_000` | Maximum distinct file IDs retained by the reader |
| `max-pending-bytes` | `128MiB` | Byte-weighted bound in addition to `max-pending` |

These limits apply to both cloud server and replication worker; only the
server's `enabled` default differs. Put their validation in
`MetaPackConfig::validate()` as the single source of truth. It rejects zero
limits, `max-pack-size` smaller than an encoded empty-pack header, zero
`try-compact-threshold`, non-finite or non-positive `compact-ratio`, and
`max-pending-bytes > max-pack-size`. Call it from `kvengine::Config::validate`,
the cloud-worker/`MergedEngineConfig` validation path, and defensively from
`MetaPacker::new`. Invalid values therefore fail both server and replication
worker configuration before any large allocation.

Add a commented `[kvengine.meta-pack]` section to `etc/config-template.toml`
showing disabled-by-default, restart-only semantics and all tuning/safety
fields. The custom deserializer, config validation, template, and online-config
skip behavior are part of the same change. The derived `OnlineConfig::update`
ignores skipped fields, while the production `ConfigController` classifies them
as `ConfigValue::Skip` and rejects direct runtime changes before persistence.
Operators change this section in the config file and restart the process; no
persist-without-live-apply path is added.

The server-owned path is:

```text
<storage.data-dir>/metas.pack
```

The file must be local to and exclusively owned by one TiKV store process. It
is not placed in DFS or shared with replication worker. Move acquisition of the
existing `<storage.data-dir>/LOCK` from `TikvServer::run` to the beginning of
`TikvServer::setup`, after creating the root and before opening rfengine,
kvengine, or MetaPack. Store the lock owner in `TikvServer`; `run` reuses it
instead of reacquiring it. A setup error drops the local lock owner and releases
the kernel lock. A separate pack lock is unnecessary because the root lock now
covers every engine and cache open.

The pack belongs to the identity of that data root. It must not be copied,
restored, or transplanted independently. A fresh or replaced volume starts with
an empty cache; acceleration begins on a later restart only when the same
persistent volume survives and normal SST application has populated the pack.
Any workflow that violates the file-ID/content identity invariant below by
resetting file-ID allocation or reusing a root for unrelated contents must
remove `metas.pack` and `metas.compact` before startup.

### Startup sequence

`TikvServer::init_raw_engines` is the integration boundary because it owns both
`RecoverHandler` construction and `Engine::open`.

```text
TikvServer::setup
  |
  +-- create storage.data-dir and acquire its existing LOCK
  +-- init_raw_engines
        |
        +-- open rfengine
        +-- create RecoverHandler
        +-- if meta pack enabled:
        |     no-follow open <data-dir>/metas.pack if it exists
        |     verify the descriptor and enforce reader limits
        |     otherwise create an empty regular pack
        |     take reader and scheduler
        |     RecoverHandler::set_meta_pack(scheduler, reader)
        +-- Engine::open(... RecoverHandler ...)
        |     load authoritative shard/Raft metadata
        |     prepare referenced files using optional packed TinyMeta
        |     replay missing entries using the same optional cache
        +-- return Engines and an unstarted optional MetaPacker
  |
  +-- construct RaftBatchSystem and remaining services
  +-- construct mutable TikvServer containing MetaPacker
  +-- defer MetaPacker worker start to TikvServer::run
  +-- return TikvServer
TikvServer::run
  |
  +-- start Node and network services
  +-- report serving/ready through existing readiness paths
```

`init_raw_engines` returns `Engines` plus the MetaPack startup state. It returns the
packer unstarted. `setup` constructs `RaftBatchSystem` and the remaining fields,
then creates a mutable `TikvServer` with the packer stored next to `raw_engines`
and returns the server. `run()` starts the worker through that owned field. No
new shared owner or background service abstraction is needed. Keep generic
`init_kv_engine`, which is also used by restore, unchanged.

The writer starts only after `Engine::open` because compaction needs a live
kvengine. Tasks produced during recovery may wait in the existing bounded
queue; dropping a task only reduces future cache coverage and does not affect
engine correctness.

The MetaPack open path must reject symlinks and non-regular files and operate on
the same no-follow file descriptor used for size validation and reading. On
Unix, also reject a link count other than one. Compaction creates its temporary
file with `create_new`, restrictive permissions, and the same regular-file
checks before atomically replacing the pack. The configured data directory is
trusted and writable only by the TiKV service account; defending against a
malicious process with write access to that directory is outside this design.

Replace the reader's unbounded `read_to_end` with sequential buffered parsing
of the unchanged format. Stop before reading beyond `max-pack-size`, retaining
more than `max-live-metas`, or accepting a record whose declared lengths exceed
the remaining byte budget. A missing file proceeds to normal creation. A stat,
type, link, open, or limit error logs a warning and skips MetaPack without
modifying the file. Existing repair/reset behavior still applies to a regular,
within-limit file after it is safely opened.

Runtime append reserves both one pending slot and the record's encoded byte
size before `try_send`; either limit may drop a cache task. The byte reservation
is an RAII permit owned by each accepted `Pack` task, so rejection, worker
processing, marshal/write failure, and stop all release it on drop. Before an
append
would cross `max-pack-size`, the worker attempts compaction. If the live set
still exceeds the limit or compaction fails, the worker becomes read-only for
the rest of the process and drops later cache writes. Compaction uses the same
streaming parser and size/live-count limits, so it cannot reintroduce the
startup allocation spike.

Compaction bounds its liveness working set by the reader, not by all engine
files. Start from at most `max-live-metas` candidate IDs already present in the
reader map, scan shard and blacklist inventories to mark only matching
candidates, and never materialize an independent engine-wide ID set.

Compaction is failure-atomic. Safely remove a stale regular `metas.compact`
under the root lock, create it with `create_new`, stream live records, flush and
sync it, retain that descriptor, rename it over `metas.pack`, and sync the
parent directory. The retained compact descriptor becomes the new writer at
its end; do not reopen the pathname. Any pre-rename failure removes the
temporary file and keeps the old writer. Any post-rename failure keeps the new
descriptor but transitions the packer to read-only rather than writing through
the old, unlinked inode.

### Failure policy

Meta pack is never allowed to make an otherwise valid store unavailable.

| Condition | Behavior |
|---|---|
| Disabled | Do not open `metas.pack`; preserve the current startup path. |
| Missing file | Create an empty pack and continue. |
| Missing or unreferenced stale file-ID entry | Treat as a cache miss or leave it inert; authoritative metadata alone selects files. |
| Detectably invalid entry for the referenced file type or table | Retry table construction once without packed metadata, then use the existing local/DFS fallback if needed. |
| Incomplete tail or malformed/unsupported writable header | Keep the existing writable repair/reset behavior, then continue. |
| Unsafe file type/link, stat/open error, or reader limit exceeded | Do not modify the file; log and continue without the cache. |
| Pack open failure | Log a warning and continue without the cache. |
| Writer-start failure | Log a warning, drop the packer, and continue with the installed read-only startup cache; disconnected scheduler clones silently drop future writes. |
| Runtime queue overflow or write failure | Preserve existing best-effort behavior; subsequent startup may have fewer hits. |

The pack never selects files or reconstructs shard state. It is consulted only
after authoritative metadata names a file ID. MetaPack identity is the physical
file ID; the format needs no generation token because an SST is immutable and
its file ID is a permanent content identity. Once assigned, the same file ID
must always name the same SST bytes across normal operation, backup, restore,
and every storage location. A restored reference that preserves an existing ID
therefore refers to the same content and may safely reuse its packed metadata;
a restore that materializes different content must allocate and reference a new
ID. Stale records for IDs no longer selected by authoritative metadata are
inert.

Binding an existing file ID to different bytes is a violation of the storage
identity contract, not a cache state that MetaPack can or should recover from.
Restore paths crossing an identity domain that cannot guarantee the same-ID,
same-content rule must remap files to fresh target IDs before publishing shard
metadata. Workflows that deliberately reset this invariant must remove the pack
artifacts while the data root is offline, as described above.

The local data directory and storage stack are trusted for integrity. Within
that threat model, "corrupt" means a torn, malformed, checksum-invalid, or
semantically inconsistent cache record detectable without rereading the
metadata being cached. The unchanged format cannot detect a maliciously
crafted or bit-corrupted record that remains structurally valid and matches all
authoritative fields. Supporting untrusted local cache contents would require
record authentication or a generation digest and is outside this design.

Before any packed size, footer, property, or offset is consumed, validate with
checked arithmetic and cross-check it against the authoritative `FileMeta`:
file type, `footer.meta_offset() == table_meta_off`, and parsed smallest/biggest
bounds. Then require SST footer/property-range validation, property checksum
validation, known enum/flag values, and complete property parsing. Expected
cache validation and I/O failures must return errors or cache misses in debug
and release builds; remove `debug_assert!(false)` from these paths and keep logs
bounded to file ID, reason, offset count, and failing position.

Fallback has two explicit phases. An early failure while opening a local IA
file with packed size/footer/offset hints retries the same local IA operation
once with `TypedTinyMeta::None` before the existing remote preparation policy.
A later failure after packed footer/properties were selected by
`SsTable::new_with_ctx` retries the same table construction once with an empty
context. Errors from an uncached attempt follow the existing local/DFS failure
path; they are not reclassified as cache errors.

`IaFile::open_for_sst` must semantically validate packed segment offsets before
accepting them. A valid vector contains at least two values, starts at zero, is
strictly increasing, keeps every value within `footer.meta_offset()`, and ends
exactly at `footer.meta_offset()`. If `footer.old_data_len() > 0`, the vector
must also contain `footer.data_len()` as the current-data/old-data boundary.
Invalid offsets do not fail startup and do not increment
`tiny_meta_segment_offsets_hit`; they are discarded and regenerated from the
current and old SST indexes. The IA open result carries a `repack_required`
bit; after table construction, the existing packing path combines the retained
validated footer/properties with the regenerated offsets and appends one
corrected record. This is construction-time state and requires no mutable
runtime offset cache or scheduler inside `IaFile`. Keep wire-format parsing and
file-type conversion unchanged. A later runtime segment-alignment error keeps
the existing read error behavior; checksum-valid semantic corruption outside
the open-time checks is excluded by the trusted-local-data model above.

`MetaPacker::start_worker` currently unwraps thread-spawn failure and must return
that error so cloud server can apply the fail-open policy. Append-open happens
before the receiver is consumed, so the packer instance remains retryable even
though `start_worker` does not retry internally. Spawn failure
happens after receiver ownership moves into the failed spawn attempt and leaves
that packer instance permanently disconnected. Cloud server makes one start
attempt and drops the packer on either error. The reader already used during
recovery remains valid for that startup, while existing scheduler clones ignore
a disconnected channel and stop populating future entries. An append-open
failure must not leave the unstarted packer owned by `TikvServer`, because
`MetaPacker::stop` could enqueue `Stop` into a channel with no worker and wait
forever.

Runtime marshal and ordinary write failures retain existing best-effort logging
and continuation semantics. A pre-rename compaction failure continues with the
old writer; a post-rename failure or exhausted size budget transitions to
read-only as specified above. A graceful `stop` remains ordered and may wait
behind queued or blocking filesystem work; adding a join handle or cancellation
is optional hardening outside this change.

Store reader entries as shared immutable values (`Arc<TinyMeta>` or equivalent)
so lookup clones do not deep-copy IA offset vectors. The wire format and public
cache semantics remain unchanged.

### Restore behavior

`RestoreShard` may replace a live shard inventory with references to source
files, but this does not require resetting MetaPack. The restore preserves a
file ID only when it preserves the immutable SST content identified by that ID.
Packed restore and any cross-identity-domain restore instead allocate fresh
target IDs and rewrite the restored metadata before proposal. Existing IDs can
reuse matching `TinyMeta`; fresh IDs naturally miss and follow the normal
local/DFS preparation and packing path.

MetaPack adds no restore-specific coordination or learner-specific protocol.
Existing `RestoreShard` coordination remains responsible for Raft,
region-membership, and restore atomicity, independently of this cache. Cache
entries cannot expose an old file inventory because authoritative shard
metadata chooses the file IDs before any MetaPack lookup.

Offline restore follows the same rule. It may retain an existing pack when all
preserved IDs retain their content identity and all newly materialized content
uses fresh IDs. If an offline workflow intentionally resets the file-ID identity
domain or reuses the data root for unrelated contents, it must acquire the root
lock, safely remove `metas.pack` and `metas.compact`, and sync the parent
directory before installing restored state. Keep the generic temporary
`init_kv_engine` restore path MetaPack-free.

### Shutdown

Stop producers first, then flush the packer, then close kvengine:

```text
server.stop
  -> node.stop
  -> region-info, lock-manager, and other apply-producing service stops
  -> MetaPackScheduler::close_and_wait_for_inflight
  -> MetaPacker::stop
  -> raft.stop_worker and raft.close_writer
  -> admission/resource/background worker stops
  -> kvengine.close
```

`node.stop` shuts down the tracked Raft/apply system, but change-set preparation
also uses detached threads. Therefore producer shutdown is enforced at the
scheduler, not inferred from thread ownership. Scheduler clones share an
accepting flag and in-flight counter: `try_pack` reserves an in-flight slot,
rechecks the accepting flag, sends or drops, then releases the slot;
`close_and_wait_for_inflight` clears acceptance and waits for existing calls to
leave. This keeps the hot path to bounded atomic operations and provides the
linearization point needed before queuing `Stop`. Late detached producers are
rejected.

`MetaPacker::stop` then drains all tasks accepted before the fence and syncs the
file while kvengine is still alive. The exact placement in
`TikvServer::force_stop` is after Node and producer-bearing service shutdown but
before `raw_engines.kv.close`; stopping the Raft writer may remain on either
side. `TikvServer` owns this ordering directly through its optional field. Do
not rely on `Drop`; abrupt termination may lose buffered cache records but
cannot lose authoritative data. Stop flush/sync errors are logged and returned
without debug assertions.

### Readiness

No readiness state changes are required. `Engine::open` remains synchronous in
`TikvServer::setup`; Node and network services start later. Both gRPC health and
HTTP readiness therefore remain unavailable until authoritative recovery has
completed, regardless of whether the cache hits, misses, repairs itself, or is
disabled.

### Observability

Keep the existing preparation counters, especially `tiny_meta_hit`,
`tiny_meta_segment_offsets_hit`, `META_PACKER_METAS_COUNT`, and total prepared
files (`components/kvengine/src/metrics.rs`). `tiny_meta_hit` records a lookup
hit before proving the metadata avoided I/O, so do not present it as an
effective-hit ratio. Add one structured terminal startup log with path,
observed size when available, configured limits, and one outcome:
`disabled`, `active`, `skipped_unsafe_file`, `skipped_limit`,
`skipped_open_error`, or `writer_start_error`. Add gauges for current pack bytes
and pending bytes, plus counters for reader-limit rejection, pending count/byte
drops, runtime read-only transition, uncached retry, regenerated IA offsets,
and corrected-record repacking. Existing engine initialization timing logs
remain the primary latency signal. Rate-limit repeated validation, queue-full,
write, and compaction warnings.

Do not add a success metric with a promised speedup. Validate benefit with a
controlled benchmark before setting operational expectations.

## Validation

### Functional tests

- Configuration: for the cloud server, an absent table and a partial
  tuning-only table stay disabled; for the replication worker, absent and
  tuning-only tables keep the pre-existing enabled default; explicit
  `enabled = true`/`enabled = false` always wins on both. Unknown
  nested keys remain visible to
  `serde_ignored`; zero/invalid limits, threshold, and ratio fail
  `MetaPackConfig::validate` through both server and cloud-worker config paths;
  `MetaPacker::new` rejects invalid direct callers; direct derived updates ignore
  the skipped field while the production config controller rejects it before
  persistence; config-file edits take effect after restart; and the config
  template contains the documented defaults.
- Disabled: cloud server starts without creating or reading `metas.pack`.
- Warm restart: a first run writes Ln SST metadata; the next run records pack
  hits while producing the same shard/file state as a disabled run.
- Empty/fresh disk: startup succeeds with zero hits and populates the pack for a
  later restart.
- Missing/stale entry: startup falls back and reconstructs the same engine
  state.
- Root provenance: stopped reset, reseed, offline-restore, and deployment
  workflows that reset the file-ID identity domain remove both pack artifacts
  before replacing root contents. Exercise each owning path in its integration
  tests.
- Incomplete/corrupt/incompatible pack: writable repair or reset succeeds and
  startup state matches the no-pack path in debug and release builds. Cover
  valid-magic invalid offsets, checked-arithmetic failures, unknown flags, and
  authoritative `FileMeta` mismatches without debug assertions.
- Safe open and reader bounds: symlinks, hard links, special files, over-limit
  byte counts, over-limit live-meta counts, oversized declared records, and a
  stat/open replacement attempt are rejected without modifying the target.
  Duplicate file IDs retain the last complete record as before.
- Queue/runtime bounds: count and byte limits independently drop work; reaching
  the file limit compacts or transitions the worker to read-only without disk
  growth; compaction obeys the same parser limits. Verify RAII byte permits are
  released on send rejection, success, marshal/write error, and stop.
- Writer-start failure: append-open and injected spawn failures keep startup
  available, disconnected scheduler clones silently drop future writes, the
  installed reader remains usable for the current startup, and shutdown does
  not retain an unstarted packer.
- Detectably invalid referenced metadata: every packed-metadata constructor
  failure retries once without the cache. Do not add a same-ID, different-content
  fallback test because that state violates the file-ID/content identity
  invariant rather than representing a recoverable cache generation.
- Invalid IA segment offsets: offsets are rejected and regenerated from the SST
  index without counting a segment-offset hit. Cover empty and singleton
  vectors, nonzero first offset, duplicate/decreasing values, out-of-range
  values, an end offset that differs from `footer.meta_offset()`, and missing
  `footer.data_len()` when old data exists. A valid old-data SST is accepted.
  Verify the construction-time correction is repacked once and used on the next
  restart.
- Uncached retry state machine: an early packed IA failure retries the same local
  file with no TinyMeta before remote preparation; a late SST-constructor
  failure retries the same table with an empty context; physical failures keep
  their original error/fallback behavior.
- Clean shutdown: accepted records are readable on the next start.
- Producer fence: a `try_pack` already in flight completes before `Stop`, while
  a detached preparation thread arriving after the fence is rejected. Verify no
  accepted task can be queued behind `Stop`.
- Root lock: a second process cannot open engines or MetaPack while the first is
  still in `setup`; setup failure releases the lock for a later process.
- Live restore: ordinary, packed, in-place, cross-keyspace, and online-snapshot
  workflows preserve IDs only for identical immutable SST content and remap
  other content to fresh target IDs before publishing shard metadata. Verify an
  existing-ID restore can reuse matching packed metadata, a remapped-ID restore
  follows the cache-miss path, and unreferenced pre-restore entries remain inert.
  Cover enabled, disabled, skipped-open, and writer-start-failed states without
  adding cache-specific restore coordination.
- Offline restore: verify preserved IDs still identify identical content and
  newly materialized content receives fresh IDs. A workflow that explicitly
  resets the identity domain must lock its storage root, remove `metas.pack` and
  `metas.compact`, and sync the directory before installing restored state.
- Compaction: inject failure before flush, sync, rename, and directory sync;
  verify pre-commit failures retain the old writer, post-rename failures never
  write through the old inode, stale `metas.compact` is handled safely, and the
  liveness scratch set never exceeds the bounded reader candidate count.
- IA, Local, and AutoIA Ln SSTs: assert their distinct consumption boundaries.
  AutoIA must still perform its existing open-phase I/O and only reuse
  footer/properties during later Ln construction.
- L0 and remote local-miss paths: assert they do not depend on or claim I/O
  savings from the pack.

Use failpoint integration tests under `tests/cloud_engine_failpoints/` for I/O
and worker-start failures because failpoints are global. Keep serialization,
repair, and compaction cases in kvengine unit tests.

### Performance test

On the same store data and machine, compare disabled and enabled warm restarts
for each supported file mode. Record:

- `TikvServer::init_raw_engines` and `Engine::open` wall time;
- effective avoided metadata reads, separated from raw packed-entry lookup
  hits;
- local and DFS metadata read count/bytes;
- peak memory and CPU during recovery.

Instrument effective reads with a benchmark-only counting `File`/DFS wrapper,
or add an explicit low-cardinality consumption counter at the point packed
footer/properties or segment offsets replace a read. The change is successful
when enabled runs preserve identical recovered state and show a repeatable
reduction in metadata I/O and/or engine-open latency. A numeric release
threshold should be chosen from the measurements, not encoded in this design.

With streaming parsing, reader peak memory is retained live payloads,
shared segment-offset vectors, hash-map overhead, allocator slack, and the
bounded parser buffer rather than an additional complete pack copy. Startup
also holds recovery-produced records waiting for the writer, bounded by both
`max-pending` and `max-pending-bytes`. Runtime compaction has the same reader
bounds, limits liveness candidates to reader IDs, and writes records
incrementally.

Benchmark near the safety limits with realistic and adversarial distributions:
mostly live IDs, many duplicate IDs, maximum-size offset vectors, misses that
enqueue records before writer start, and a compaction at the pack limit. Record
peak heap, queued bytes, parse/compaction CPU, and the cost of the scheduler's
in-flight atomics on the apply path. Verify repeated lookups share offset
storage rather than copying vectors.

## Rollout and rollback

Roll out behind `kvengine.meta-pack.enabled`, first to canary stores whose data
volumes persist across restart, then expand after verifying fallback and
shutdown. Docker Compose's named volumes satisfy this condition unless they are
explicitly deleted; ordinary-server Kubernetes persistence depends on its
external StatefulSet/PVC policy. The format is already versioned and
disposable; rollback can disable the feature or run an older binary. Before
running an older binary, remove `[kvengine.meta-pack]` from configuration and
then run that binary's `--config-check`; the older schema rejects the new table
as unknown. The older binary may leave or reset the pack file, causing only loss
of acceleration on a later enabled start, not loss of authoritative data.
When rollback follows provenance loss or suspected cache corruption, stop the
server and remove `metas.pack` and `metas.compact` without following links before
starting either binary.

Update `components/cloud_server/MAINTAINER_GUIDE.md` with the durable early-lock,
MetaPack ownership, file-ID/content identity, restore behavior, and
shutdown-order invariants when implementing this design; its current lifecycle
text describes lock acquisition in `run`.
