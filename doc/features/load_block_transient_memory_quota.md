# Load-Block Transient Memory Quota

## Problem

`block-cache-capacity` only controls resident SST block cache bytes after a
block has already been materialized and inserted into cache.

The recent OOM cases show another memory bucket is still effectively
unbounded on the `kvengine` read path:

- cache miss
- read compressed bytes from local SST
- optional decrypt temp buffer
- decompress into a new block buffer
- return / materialize the block

These bytes exist before the block enters block cache, so they are not
governed by `block-cache-capacity`.

The hottest known path is:

- `SsTableCore::load_block()`
- `SsTableCore::load_block_by_addr_len()`
- `SsTableCore::read_block_from_file()`
- `LocalFile::read()`

Code references:

- `components/kvengine/src/table/sstable/sstable.rs`
- `components/kvengine/src/table/file.rs`

There is already a separate quota for whole-file snapshot downloads:

- `strict_file_memory_quota`
- `components/kvengine/src/shard.rs`
- `components/kvengine/src/dfs/mod.rs`

That quota only caps `prepare_file()` / `read_file_with_size_hint()` style
whole-file residency. It does not cap per-block miss-path materialization.

## Goals

- Bound transient memory on the `kvengine` SST block miss path.
- Keep this control semantically separate from resident block cache capacity.
- Reuse existing `MemoryQuota` / wait-timeout style where practical.
- Keep V1 small enough that `@TiKV-Developer` can implement it on a clean
  branch without reopening the older unified-cache scope.

## Non-goals

- Do not redefine `block-cache-capacity`.
- Do not change block cache fill / no-fill policy.
- Do not try to solve every read-path allocation in one patch.
- Do not make `cloud-worker` the primary design center for this round.
- Do not make `txn_file` / FTS / columnar paths part of V1 unless implementation
  reuse is trivial after the SST path is stable.

## V1 Scope

V1 covers only the SST block materialization path in `kvengine`:

- `SsTableCore::load_block_by_addr_len()`
- `SsTableCore::read_block_from_file()`

More concretely:

- cache hit: no quota
- cache miss: quota applies before the real file read / decrypt / decompress
- resident bytes inserted into block cache: still governed only by
  `block-cache-capacity`

This matches the currently validated hotspot and avoids turning the first patch
into a broad "all read paths" refactor.

## Design Overview

Add a dedicated `load_block` transient-memory quota inside `kvengine`.

Suggested config shape:

```toml
[kvengine]
load-block-memory-quota = "8GiB"   # or "10%"
load-block-wait-timeout = "2s"
```

Suggested semantics:

- `load-block-memory-quota`
  - total in-flight budget for SST block materialization
  - independent from `storage.block-cache.capacity`
- `load-block-wait-timeout`
  - max time a block miss may wait for transient quota before failing

The implementation should use a dedicated `Arc<MemoryQuota>` rather than
sharing the existing `strict_file_memory_quota`, because the two quotas protect
different memory buckets and should be tuned independently.

## Injection Point

Primary hook:

- `SsTableCore::load_block_by_addr_len()`

Reason:

- this is the first place where we know the access is a cache miss path
  candidate and already know the compressed block length
- it is early enough to bound concurrency before the actual read happens
- it keeps cache-hit behavior unchanged
- it naturally covers both:
  - `fill_cache=true` miss materialization behind the block-cache placeholder
  - `fill_cache=false` direct miss reads that are not deduplicated by cache

The real read / decode still happens in:

- `SsTableCore::read_block_from_file()`

Implementation note:

- the SST path has both sync and async entrypoints today:
  - `load_block_by_addr_len()`
  - `load_block_by_addr_len_async()`
- V1 therefore needs paired reserve helpers, not only the current
  async-only `dfs::reserve_quota_async(...)` pattern

## Accounting Model

V1 should use a conservative upper bound, not an exact allocator trace.

### What to count

At minimum, the transient quota should cover:

1. compressed read bytes
2. decrypt temporary bytes when encryption is enabled
3. decompressed output bytes

### Why this is a two-stage reservation

For compressed SST blocks, the decompressed size is not always available as an
exact number before decode starts:

- `LocalFile::read()` only knows compressed `length`
- `lz4::block::decompress(..., None)` does not provide the output size upfront
- `zstd` can often derive content size from the frame header, but not all paths
  are equally cheap or guaranteed

So V1 should not pretend it can always do one exact upfront reservation.

Recommended V1 model:

1. Reserve `stage1 = compressed_length`
   - plus another `compressed_length` when decrypt temp is needed
2. After checksum validation, before decompress result is materialized:
   - reserve additional bytes for the decompressed output
   - for `zstd`, use frame content size when available
   - for `lz4`, use a conservative configured ceiling for V1 instead of
     pretending we always know the exact output size before decode
3. Release quota by RAII guard when block materialization finishes
4. Allow partial early release when one intermediate buffer is no longer needed
   if that is easy to implement via `OwnedAllocated::free(...)`

The key requirement is not perfect precision. It is to ensure concurrent misses
cannot create an unbounded transient heap spike.

## Failure Semantics

Use bounded wait + timeout fail, consistent with the existing
`strict_file_memory_quota` pattern.

Recommended behavior:

- try to reserve quota
- if quota is unavailable, wait with bounded backoff
- if wait exceeds `load-block-wait-timeout`, return a typed memory-pressure
  error

V1 can reuse the existing top-level error shape:

- bubble up as `kvengine::Error::MemoryLimitExceeded(requested_size)`

Reasons:

- remote coprocessor already maps `MemoryLimitExceeded` to HTTP `503`
- no need to invent a brand-new cross-layer retry contract in the first patch
- local read paths can still fail fast instead of OOMing the process

Important implementation detail:

- `SsTableCore::read_block_from_file()` currently returns `table::Result<Bytes>`
- if the quota timeout is surfaced only as a plain `table::Error::Io(...)`,
  the typed `MemoryLimitExceeded` signal will be lost before reaching
  `cloud_worker`
- V1 therefore needs a typed preservation path across `table::Error ->
  kvengine::Error`, for example:
  - add a dedicated table-layer memory-pressure variant
  - map that variant back to `kvengine::Error::MemoryLimitExceeded(...)`
  - keep generic I/O failures unchanged

If we later need to distinguish whole-file quota vs block-materialization quota
in user-facing errors, that can be a follow-up typed variant. It is not
required for V1 correctness.

## Wiring

This needs to become a real `kvengine` capability, not a
`cloud-worker`-only knob.

Recommended wiring:

1. add config fields to `components/kvengine/src/config.rs`
2. create the dedicated `Arc<MemoryQuota>` during engine/bootstrap setup
3. carry it through the `kvengine` object graph into SST readers
4. make `SsTableCore` own or reference that quota

Do not stop at `SnapCtx.strict_file_memory_quota`, because that would keep the
feature effectively centered on remote worker snapshot construction.

## Metrics

V1 should at least expose:

- `kv_engine_load_block_memory_quota_in_use_bytes`
- `kv_engine_load_block_memory_quota_acquired_bytes_total`
- `kv_engine_load_block_memory_quota_wait_seconds`
- `kv_engine_load_block_memory_quota_wait_timeout_total`

Optional but useful:

- `kv_engine_load_block_memory_quota_acquire_total{result="ok|timeout"}`

This is enough to answer:

- are we actually bounding in-flight bytes?
- are timeouts frequent?
- is the cap too small or just right?

## Tests

Minimum V1 coverage:

1. unit test for quota wait / timeout helper
2. failpoint test that forces quota exhaustion on SST block load and verifies:
   - the path fails with `MemoryLimitExceeded`
   - the process does not hang forever
3. regression test that cache hit path does not consume the transient quota
4. regression test that quota is released after block materialization completes

If test ergonomics are easier, reuse the style already used around:

- `prepare_file_memory_limit_exceeded`
- `test_construct_snapshot_preserves_memory_limit_exceeded`

## Rollout Notes

- Start with SST path only.
- Keep default conservative rather than aggressive.
- Watch timeout rate before widening coverage.
- After SST path is stable, we can decide whether `TxnFile::load_block()` and
  other metadata-heavy paths should reuse the same quota.

## Implementation Steps

1. Add `kvengine` config entries for transient block-load quota and wait
   timeout.
2. Introduce a dedicated `Arc<MemoryQuota>` for SST block materialization.
3. Thread that quota into `SsTableCore`.
4. Reserve quota on cache miss before file read.
5. Add second-stage reservation for decompression output.
6. Return `MemoryLimitExceeded` on wait timeout.
7. Add metrics.
8. Add minimal failpoint / regression coverage.
