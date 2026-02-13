# Fetch Necessary WAL Chunks in `RealWalFetcherIo::fetch_from_dfs`

## Background

`replication_worker` reconstructs committed raft state by replaying WAL from
upstream TiKV stores into a local `merged_engine`.

At a high level:

```
WalTargetFetcher -> WalFetcher -> (store HTTP | DFS) -> Worker -> merged_engine
```

- **Targets**: `WalTargetFetcher` periodically computes a target timestamp and a
  per-store progress target `(epoch, offset)` (`components/replication_worker/src/wal.rs`).
- **Fetching**: `WalFetcher` picks a subset of stores per batch, fetches the WAL
  bytes needed to advance each store toward its target, and sends
  `FetchedWalsBatch` back to the worker (`components/replication_worker/src/wal_fetcher.rs`).
- **Applying**: the worker calls `MergedEngine::update_wal(store_id, epoch, start_off, end_off, reader)`,
  and calls `MergedEngine::rotate_wal` when a closed epoch is fully applied
  (`components/replication_worker/src/worker.rs`).

### WAL in DFS (object storage)

rfengine uploads WAL to object storage as **WAL chunks**:

- Each chunk covers a byte range of a single epoch WAL file: `[start_off, end_off)`.
- Chunk keys encode `(epoch, start_off, end_off)`.
- The final chunk of an epoch is marked with a `.last` suffix (`last = true`).

Default sizes (configurable in rfengine):

- WAL epoch (WAL file) target size: 512MB (`rfengine.target-file-size`)
- WAL chunk target size: 64MB (`rfengine.wal-chunk-target-file-size`)

Relevant code:

- Chunk key format: `components/rfengine/src/utils.rs` (`wal_chunk_file_key*`, `WalChunkMeta`).
- Chunk integrity rules: `components/native_br/src/common.rs` (`collect_wal_chunk_metas`).
- Range readers over chunk files: `components/native_br/src/wal.rs` (`LocalWalChunksReader`).

## Problem statement

`RealWalFetcherIo::fetch_from_dfs` currently loads **all WAL chunks of an epoch**
on the first DFS access of that epoch, caches the assembled data, and then
serves future reads by slicing with `range_reader`.

Code locations:

- DFS fetch entrypoint: `components/replication_worker/src/wal_fetcher.rs:417`
- Full-epoch DFS load and cache: `components/replication_worker/src/wal_fetcher.rs:332`

Current behavior (simplified):

1. List + download **all chunk files** of `epoch_id` from DFS by calling
   `collect_wal_chunks_with_retry(..., backup_offset = u64::MAX)` (forces `.last`).
2. Assemble them into one `AssembledWalData` (typically `LocalWalChunks`).
3. Cache per store + epoch.
4. Return `wal_data` and use `range_reader(start_off, end_off)` on apply.

This is expensive for the common case where:

- `start_off` is near the end of the epoch (already applied most of the WAL), and
- only a small delta is needed to reach the current target.

It also bakes in assumptions that are only correct for “whole epoch” caching:

- `rotate = end_off == wal_len` where `wal_len = wal_data.lock().len()`
  (`components/replication_worker/src/wal_fetcher.rs:428`).
  This assumes the cached data starts at 0 and represents the full epoch.

## Goals

1. **Fetch only necessary chunk files from DFS** to cover the requested WAL byte
   range for this fetch (plus chunk boundary requirements).
2. **Do not waste extra bytes**: if the last required chunk extends past the
   target end offset, keep the extra bytes in cache so subsequent fetches within
   that chunk do not re-download.
3. **Preserve correctness** of:
   - store progress updates (`start_off`/`end_off`),
   - rotation (`rotate_wal`) behavior,
   - `AssembledWalData::range_reader` semantics.
4. Keep the design simple, localized, and production-ready.

## Non-goals

- Changing rfengine’s chunking strategy or chunk sizes.
- Introducing a global LRU/eviction subsystem.
- Changing WAL target selection.

## Proposed design

### 1) Pass the requested range into DFS fetch

The DFS fetch path needs both `start_off` and the requested end to determine the
minimal set of chunks to download. Today DFS fetch only receives `target`, so it
cannot avoid “whole epoch” materialization.

Change `WalFetcherIo::fetch_from_dfs` (currently at
`components/replication_worker/src/wal_fetcher.rs:235`) to accept the same range
parameters the store endpoint uses:

```rust
async fn fetch_from_dfs(
    &self,
    store_id: u64,
    epoch_id: u32,
    start_off: u64,
    end_off: u64, // 0 means "read to end-of-epoch" (when possible)
) -> Result<(SharedWal, u64 /* effective_end_off */, bool /* rotate */)>;
```

Update call sites in `fetch_one_store` to pass `start_off` and the already
computed `end_off` (`components/replication_worker/src/wal_fetcher.rs:876`).

Rationale:

- This mirrors `/rfengine/wal_chunk` semantics and makes DFS and store fetch
  paths symmetric.
- It enables DFS to fetch only the chunk window that overlaps the requested
  range.

### 2) Cache a contiguous “chunk window”, not a whole epoch

Keep a per-store cache entry for the current epoch, but allow the cached WAL to
represent **only a contiguous subset of chunks**:

```
[cache_start_off, cache_end_off)
```

This is represented by `AssembledWalData::LocalChunks(LocalWalChunks)` where
`LocalWalChunks` stores:

- `Vec<WalChunkMeta>` (absolute offsets)
- `Vec<WalChunkDataHolder>` (temp local files containing compressed chunk bytes)

Properties:

- The cache can start at an offset > 0 (the start of the chunk that contains
  the requested `start_off`).
- The cache end is the end of the last cached chunk (often beyond the target
  `end_off`).
- The cache can be extended by appending later chunks.

This directly addresses the “last necessary chunk contains extra bytes” issue:
the cache stores full chunks; apply still slices to `[start_off, end_off)`.

### 3) Reuse native_br’s meta integrity logic without downloading all chunks

`native_br::common::collect_wal_chunks_with_retry` already implements listing,
retry, and integrity checks, but it always downloads all chunks described by the
returned metadata list.

To reuse the integrity logic while allowing replication_worker to download only
the required chunk subset, add a meta-only helper in
`components/native_br/src/common.rs`:

```rust
pub fn collect_wal_chunk_metas_with_retry(
    tag: &str,
    ctx: &CollectWalChunksContext,
    epoch_id: u32,
    end_off: u64,
) -> Result<(Vec<WalChunkMeta>, u64 /* last_end_off */, bool /* has_last_chunk */)>;
```

Semantics should mirror `collect_wal_chunk_metas` (documented at
`components/native_br/src/common.rs:567`):

- `end_off == 0`: return the currently available contiguous chunk sequence.
- `end_off == u64::MAX`: require that the `.last` chunk is present.
- `end_off > 0`: require that the returned sequence reaches at least `end_off`.

This function should:

- List objects for the epoch.
- Parse metas and compute the integral sequence via `rfengine::get_integral_wal_chunks`.
- Apply the same retry strategy as the existing collection path.
- Return `last_end_off` (end offset of the last returned chunk) and whether
  `.last` is present.

### 4) Select the minimal chunk slice needed for a range

`LocalWalChunksReader` requires that the metas cover a contiguous offset range;
it cannot handle gaps.

Given an integral chunk meta sequence and a requested apply range
`[start_off, apply_end)`, select:

- `start_idx`: first meta where `meta.end_off > start_off`
- `end_idx`: first meta where `meta.end_off >= apply_end` (inclusive)

Fetch and cache metas in `[start_idx, end_idx]` (contiguous).

Example:

```
chunk size = 64MB

  256     320     384     448
   |-------|-------|-------|
     C4      C5      C6

request: start=330, end=350
need: C5 only (covers [320,384))
cache: [320,384)
apply: [330,350)
```

### 5) Extend the cache incrementally (avoid re-downloading)

To preserve the “don’t waste extra data” requirement across multiple fetch
rounds, the DFS cache must support incremental extension.

Add an append API to `LocalWalChunks` in `components/native_br/src/wal.rs`:

```rust
impl LocalWalChunks {
    pub fn append_chunks(
        &mut self,
        chunks: Vec<(WalChunkMeta, WalChunkDataHolder)>,
    ) -> Result<()>;
}
```

Rules:

- If the cache is non-empty, the first appended chunk must start at the current
  cache end (`self.end_off()`).
- Appended chunks must be contiguous (`prev.end_off == next.start_off`).
- Appending is rejected if `online_chunk` is set.

`RealWalFetcherIo::fetch_from_dfs` can then:

- Download only the missing metas whose `start_off >= cache_end_off`.
- Append them to the cached `LocalWalChunks`.

If contiguity fails (e.g. abnormal overlapping chunk rewrites changed
boundaries), rebuild the cache from scratch for the requested range. This keeps
the steady-state fast path simple and handles rare edge cases safely.

### 6) DFS fetch behavior: progress, rotation, and return values

Inputs:

- `start_off`: current store WAL progress offset.
- `end_off`:
  - `end_off > 0`: fetch up to this offset.
  - `end_off == 0`: fetch as far as possible toward end-of-epoch; rotate only
    when the epoch’s `.last` chunk is present and applied.

Algorithm (per store + epoch):

1. **Cache hit fast path**:
   - If cache covers the requested range, return without listing/downloading.
2. **Collect metas**:
   - For `end_off > 0`:
     - Try strict `collect_wal_chunk_metas_with_retry(..., end_off)`.
     - If strict fails due to missing data, fall back to `end_off=0` to learn
       the available tail and apply only what exists (no overshoot).
   - For `end_off == 0`:
     - Try strict `end_off=u64::MAX` (need `.last`).
     - If strict fails, fall back to `end_off=0` and apply only what exists.
3. **Choose minimal meta slice** covering `[start_off, apply_end)`.
4. **Download + build/extend cache**:
   - Download only missing chunk files into the per-store cache directory.
   - Create or append `LocalWalChunks`.
5. **Compute return tuple**:
   - `effective_end_off`:
     - Never greater than the requested `end_off` when `end_off > 0`.
     - For `end_off == 0`, equals the farthest available end offset.
   - `rotate`:
     - `true` iff the cached chunks include the `.last` chunk *and*
       `effective_end_off` equals the epoch end offset.

When `rotate` is true, remove the cache entry (same lifecycle as today) so the
epoch’s temp files are dropped after apply.

### 7) Rotation correctness: avoid `len()`-based assumptions

With partial-window caching, `AssembledWalData::len()` is no longer equivalent
to the epoch end offset. Rotation must be derived from chunk metadata:

- Use `LocalWalChunks::has_last_chunk()` and `LocalWalChunks::end_off()`
  (absolute offsets) rather than `AssembledWalData::len()`.

This replaces the current logic at `components/replication_worker/src/wal_fetcher.rs:428`.

### 8) Apply safety: never apply bytes beyond target

Even if the cached last chunk ends beyond the requested `end_off`, the worker
must only apply `[start_off, end_off)`:

- The worker already does this by calling `range_reader(start_off, end_off)`
  (`components/replication_worker/src/worker.rs:1467`).
- DFS fetch must ensure it returns `effective_end_off <= requested_end_off` when
  `requested_end_off > 0`.

## Failure handling

### When the requested end is not yet available in DFS

To avoid turning transient “DFS not caught up yet” into a
`WalChunkIntegrityError` (which is currently considered force-advance eligible),
prefer making progress when possible:

- If the available contiguous chunk end offset is `> start_off`, return a
  smaller `effective_end_off` (partial progress) instead of failing.
- If no progress is possible (available end `<= start_off`), return
  `WalChunkIntegrityError` so higher layers can apply existing tolerance rules.

This mirrors store fetch’s partial content behavior and avoids unnecessary force
advance in the common “still uploading” case.

## Observability (recommended)

Add lightweight instrumentation for DFS fetch:

- Cache hits (served without DFS listing/downloading).
- Number of chunks downloaded per fetch.
- Bytes downloaded from DFS (distinct from bytes applied).

These are not required for correctness but make performance gains measurable.

## Testing plan

1. **Unit tests** for meta slice selection:
   - start in the middle of a chunk
   - start at a chunk boundary
   - end at a chunk boundary
   - multi-chunk spans

2. **Unit tests** for `LocalWalChunks::append_chunks`:
   - contiguous append (reader correctness)
   - non-contiguous append (error)
   - append into empty

3. **Integration-style test** for DFS incremental fetch:
   - Use a fake DFS backed by local files and known WAL chunk keys.
   - Fetch a small tail range and assert only required chunks are downloaded.
   - Fetch again within cached range (no download).
   - Fetch beyond cached end (download only new chunks).
   - Fetch with `end_off == 0` and `.last` present (rotate=true, cache cleared).

## Rollout considerations

- Scope is limited to `replication_worker` WAL fetching and small extensions to
  `native_br` WAL utilities.
- Worker spool/cache directories remain the same; best-effort stale cleanup
  (`components/replication_worker/src/wal_spool.rs`) continues to work.
- Store fetch behavior is unchanged.

