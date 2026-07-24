# Block Cache Entry Pinning

## Status

This document describes the block-cache entry lifetime implemented by
`kvengine`. It also records the correctness tests, capacity trade-offs, and
performance results required when changing that lifetime.

## Problem

The previous block cache stored data blocks as `Bytes`. A cache lookup cloned
the `Bytes`, so a reader could safely continue using the backing memory after
the cache mapping was evicted. The cloned `Bytes` did not, however, retain the
cache entry itself. Another reader could therefore miss on the same cache key
and load, verify, decompress, and allocate the same logical block again while
the first reader still used it.

`Bytes` backing-memory ownership cannot be used as the cache-entry reference
count. In-memory files return slices of a whole-file `Bytes`, and `Bytes` can
also be backed by static data or an external owner. Those references describe
the payload allocation, not whether a reader holds a particular block-cache
entry.

## Goals

- Give a cache hit an explicit entry handle.
- Keep the key-to-entry mapping reusable while that handle is pinned.
- Preserve zero-copy block reads and slices.
- Preserve cache-neutral reads: a hit is reused, while a miss with
  `fill_cache = false` is not admitted.
- Let operators choose between request-lifetime pinning with a soft capacity
  and a strict capacity that may evict entries still used by readers.
- Keep the hot-path overhead bounded and measure it separately from avoided IO.

## Non-goals

- Do not make mutable block data shareable. Cached blocks remain immutable.
- Do not make `Bytes::is_unique` part of cache correctness.
- Do not copy an in-memory-file block merely to give it an independent backing
  allocation.
- Do not make the configured capacity account for every allocation retained by
  a whole-file `Bytes` owner.
- Do not add synchronous, all-shard cache maintenance to handle destruction.

## Configuration And Capacity Semantics

`kvengine.block-cache-strict-capacity-limit` selects the capacity behavior and
defaults to `false`.

| Value | Entry behavior | Capacity behavior |
| --- | --- | --- |
| `false` | A returned cache entry is pinned until its handle is dropped. | Soft limit. Pinned entries are skipped during capacity eviction and can temporarily make weighted usage exceed capacity. |
| `true` | Returned bytes remain memory-safe, but the cache mapping is not pinned against capacity eviction. | Strict limit using the existing quick-cache eviction behavior. A later request may reload a block still used by an earlier reader. |

The strict mode is an explicit compatibility and memory-bound option. It does
not claim request-lifetime cache-entry reuse. The soft mode matches RocksDB's
handle-pinning behavior during the request, subject to one release difference:
`quick_cache` does not receive a callback when the final external handle is
dropped. An overweight shard becomes evictable and converges on a later
mutation or an explicit capacity update rather than synchronously on release.

Calling global `set_capacity()` from every handle destructor would lock and
walk every cache shard. If release convergence proves material in production,
it should be implemented as per-shard or batched maintenance instead.

## Class And Ownership Model

```text
BlockCache
  -> quick_cache::Cache<BlockCacheKey, CacheItem, BlockWeighter,
                        BlockCacheLifecycle>
       -> CacheItem::Block(Arc<Bytes>)
       -> CacheItem::Index(Arc<Index>)
       -> CacheItem::Filter(Arc<BinaryFuse8>)

block lookup result
  -> BlockHandle::Cached(Arc<Bytes>)
  -> BlockHandle::Owned(Bytes)

TableIterator
  -> BlockIterator
       -> current BlockHandle

TxnChunkIterator
  -> TxnChunkBlockIterator
       -> current BlockHandle
```

`BlockHandle` is intentionally not cloneable and does not expose an owned
`Bytes` conversion or the underlying `Arc`. Iterators may keep private derived
`Bytes` slices for parsing, but they must retain the corresponding handle until
all such slices are replaced or dropped.

`BlockCacheLifecycle::is_pinned` checks whether an entry-level `Arc` has an
external reference. Quick-cache performs eviction under the shard write lock,
while cache hits clone values under the shard read lock. A count indicating no
external handle therefore cannot race with a new handle from the same mapping.
A concurrent drop can only cause a conservative extra pin check.

The lifecycle preserves quick-cache's default behavior of deferring the first
evicted values until after the shard lock is released. Dropping a last block or
index allocation inside the shard write lock would increase contention.

## Read Semantics

| Cache mode | Lookup | `fill_cache` | Result |
| --- | --- | --- | --- |
| Quick | hit | either | Reuse the cached entry; pin it only in soft-capacity mode. |
| Quick | miss | `true` | Load and attempt admission, then return the loaded entry. |
| Quick | miss | `false` | Load a private `Owned` block without admission. |
| None | miss | either | Load a private `Owned` block. |

Synchronous and asynchronous paths have identical semantics. Quick-cache's
placeholder continues to coalesce concurrent loaders for the same missing key.

## Weight Accounting

The cache weight includes:

- the block-cache key and inline `CacheItem`
- the payload length
- the heap object held by each entry-level `Arc`
- the two reference-count words in the `Arc` control block

Allocator bookkeeping and shared whole-file backing allocations remain outside
the estimate. The estimate must not silently become smaller merely because
changing `Block(Bytes)` to `Block(Arc<Bytes>)` shrinks the enum's inline size.

## Correctness Tests

- Hold a data-block handle, apply eviction pressure, and verify a second lookup
  does not call the loader in soft mode.
- Verify strict mode stays within capacity and permits the held mapping to be
  evicted and reloaded.
- Drop the final handle and verify a subsequent mutation can evict the entry.
- Verify `fill_cache = false` reuses hits but does not admit misses.
- Verify `BlockCache::None` never retains a loaded block.
- Verify pinning works for a block sliced from a shared `InMemFile` backing.
- Verify SST data, old-version data, and TxnChunk iterators retain the current
  block handle while parsing derived slices.
- Verify index and filter entries use the same configured pin policy.
- Verify synchronous and asynchronous same-key misses execute one loader.
- Verify capacity shrink preserves pinned entries only in soft mode.

## Performance Model And Benefit Accounting

Let:

- `H` be the existing cache hit rate.
- `delta H` be the additional hit rate obtained by preventing reloads of
  reader-held entries.
- `C_miss` include read, checksum, decryption, decompression, and allocation.
- `C_hit` be the cache lookup and handle cost.

The incremental benefit of entry pinning is approximately:

```text
delta H * (C_miss - C_hit)
  - H * incremental_handle_cost
  - admissions * Arc_allocation_cost
  - eviction_candidates * pin_check_cost
```

Only `delta H`, not the full hit rate, is attributable to entry pinning. For one
million block requests:

| Hit rate | Existing misses | Loads avoided by the cache as a whole | Loads avoided by each additional 0.1 percentage point from pinning |
| ---: | ---: | ---: | ---: |
| 10% | 900,000 | 100,000 | 1,000 |
| 30% | 700,000 | 300,000 | 1,000 |
| 50% | 500,000 | 500,000 | 1,000 |
| 70% | 300,000 | 700,000 | 1,000 |
| 90% | 100,000 | 900,000 | 1,000 |
| 95% | 50,000 | 950,000 | 1,000 |
| 99% | 10,000 | 990,000 | 1,000 |

Low-hit-rate workloads put the most pressure on admission allocation and
eviction scans. High-hit-rate workloads perform more handle operations but far
fewer entry allocations. The previous data-block hit already cloned a `Bytes`;
the pinned implementation replaces that backing-memory reference operation
with an entry-level `Arc` operation rather than copying the payload.

## Benchmark Plan And Results

The `block_cache` microbenchmark covers:

- hit throughput for 4 KiB, 16 KiB, and 64 KiB blocks
- 10%, 30%, 50%, 70%, 90%, 95%, and 99% hit mixes
- duplicate-load prevention while a first reader retains the block
- 1, 8, and 32 concurrent readers for hot-entry reference-count contention

The correctness suite separately covers strict/soft eviction pressure, weighted
capacity overage, release convergence, loader invocation count, and
synchronous/asynchronous loader coalescing. Production evaluation should also
report:

- operations per second and latency distribution
- measured hit rate and incremental `delta H`
- loader invocation count
- peak weighted size divided by configured capacity
- peak RSS or allocated bytes
- capacity convergence after handles are released

### Microbenchmark Results

Results below were collected on 2026-07-24 from an ARM64 Kunpeng 920 system
with 128 logical CPUs, Linux 6.17, and
`rustc 1.95.0-nightly (842bd5be2 2026-01-29)`. They are Criterion median
estimates. The baseline stores the same `CacheItem` variants but keeps data
blocks directly as `Bytes`; `entry_arc` is the implemented `Arc<Bytes>` entry
handle. Only absolute medians are compared because Criterion's saved
"change" values can refer to an earlier benchmark definition.

<!-- BLOCK_CACHE_BENCHMARK_RESULTS_BEGIN -->

Pure cache hits did not regress in this environment:

| Block size | `Bytes` baseline | Entry handle | Entry-handle difference |
| ---: | ---: | ---: | ---: |
| 4 KiB | 91.34 ns | 41.14 ns | 55.0% lower |
| 16 KiB | 83.23 ns | 44.31 ns | 46.8% lower |
| 64 KiB | 90.96 ns | 41.43 ns | 54.5% lower |

The controlled hit-rate benchmark performs only cache lookup and a private
4 KiB allocation on miss. It deliberately excludes disk, checksum,
decryption, and decompression, so it measures CPU bookkeeping rather than end
to end read benefit:

| Hit rate | `Bytes` baseline | Entry handle | Entry-handle difference |
| ---: | ---: | ---: | ---: |
| 10% | 103.46 ns | 91.35 ns | 11.7% lower |
| 30% | 120.07 ns | 85.15 ns | 29.1% lower |
| 50% | 133.90 ns | 81.51 ns | 39.1% lower |
| 70% | 148.54 ns | 77.96 ns | 47.5% lower |
| 90% | 161.31 ns | 71.32 ns | 55.8% lower |
| 95% | 165.97 ns | 69.88 ns | 57.9% lower |
| 99% | 167.92 ns | 68.71 ns | 59.1% lower |

The miss path is identical in both sides of this benchmark. As hits become
more common, the cheaper entry-`Arc` clone accounts for more of the mix, so the
measured difference grows. This is an implementation-specific CPU result, not
a claim about the end-to-end value of a particular production hit rate.

In the retained-entry case, shrinking and restoring capacity while holding a
64 KiB block produced these results:

| Mode | Median | Loader calls |
| --- | ---: | ---: |
| `Bytes` mapping evicted and reloaded | 2.574 us | 2 |
| Entry mapping pinned and reused | 556.13 ns | 1 |

Pinning reduced this synthetic operation by 78.4% and, more importantly,
removed the duplicate loader call. A production loader includes storage IO and
block verification/decryption/decompression, so loader calls avoided are the
portable benefit metric; the 78.4% CPU number is not portable.

The hot-entry concurrency benchmark is not stable enough for a production
claim. The 1-thread run measured 46.20 ns for the baseline and 40.08 ns for the
entry handle. A 32-thread run measured 485.38 ns and 412.84 ns respectively.
Two 8-thread runs changed direction: one measured approximately 161.95 ns
versus 431.12 ns, while a repeat measured 337.87 ns versus 172.46 ns. Thread
placement, shared reference-count cache-line movement, and benchmark thread
startup dominate this setup. Production rollout must therefore compare
request latency and CPU at fixed affinity/topology; the microbenchmark does
not prove that multi-core contention is absent.

<!-- BLOCK_CACHE_BENCHMARK_RESULTS_END -->

The implementation meets the no-per-hit-allocation and single-loader
correctness targets. Single-thread hit throughput also meets the initial
3-5% regression guard on this host. The multi-thread guard remains unresolved
because the measurements are topology-sensitive and one run exceeded it; this
must remain a rollout metric rather than being treated as passed.

### Benefit Interpretation For Small Memory And Large Storage

For one million requests, the hit-rate table in the previous section describes
the benefit of the cache as a whole. Entry pinning can claim only the additional
loads prevented while a reader still holds an otherwise evicted entry. Define
that observed fraction as `delta H`:

```text
avoided duplicate loads = 1,000,000 * delta H
IO benefit              = avoided duplicate loads * measured loader cost
soft-capacity cost       = peak pinned weighted bytes above capacity
```

For example, increasing effective reuse by 0.1 percentage point avoids 1,000
duplicate loads per million requests at every base hit rate. The relative
impact is much larger when the base hit rate is 99% (10,000 ordinary misses)
than when it is 10% (900,000 ordinary misses), even though the absolute 1,000
is identical.

Small-memory, large-storage deployments have high churn and potentially large
miss cost, so preventing even a small number of duplicate remote or disk loads
can be valuable. They also have the least memory headroom. In soft mode the
configured capacity is not an RSS bound: temporary overage is approximately
the weighted size of distinct entries retained by in-flight readers, plus
allocator and shared-backing memory that the weighter cannot see. The overage
is bounded by request concurrency and handle lifetime operationally, but is not
bounded by cache capacity in the type system. Measure `delta H`, loader calls,
peak weighted-size/capacity, peak RSS, CPU, and P99 latency together.

Use soft mode when avoided duplicate loading and request-lifetime reuse justify
that measured headroom. Use strict mode when the memory bound is dominant; it
preserves payload safety but intentionally gives up the incremental
cache-entry-reuse benefit.
