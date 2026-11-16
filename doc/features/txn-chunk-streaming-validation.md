# Transaction chunk streaming validation

## Reproduce the memory comparison

```sh
cargo test -p cloud_worker --features tikv/jemalloc --lib \
  measure_txn_chunk_streaming -- --ignored --nocapture --test-threads=1
```

The opt-in fixture is
[`streaming_bench.rs`](../../components/cloud_worker/src/txn_chunk/streaming_bench.rs).
It compares streaming reception with a reproduction of the buffered
receive/checksum/build path from `106f3eb376`. Both use the unchanged builder,
API/file format V2, and a 64 KiB target block size. The producer lazily encodes one
entry at a time and emits fixed-size fragments, including the trailing CRC32;
it never retains the complete request.

Receive/build timing includes lazy generation, reception, validation, and builder
insertion. Finalization is timed separately, after releasing input storage, while
retaining the builder and materializing its output. Neither phase includes PD,
network transport, or DFS. A separate thread samples jemalloc `stats.allocated`
approximately every millisecond; phase boundaries are sampled explicitly.
Reported heap values are increases over each scenario's starting allocation.
They exclude allocator metadata/RSS and are **sampled peaks**, not exact
allocation-event peaks. Short-lived allocations and thread-cache statistics can
introduce sampling error.

## Local diagnostic results

Measured on Linux x86-64 with `nightly-2026-01-30` and the unoptimized test
profile, 2026-11-16. These are single diagnostic runs, not production throughput
targets; rerun an optimized build on representative hardware before drawing
latency or CPU conclusions. Each arrow means **buffered → streaming**.

| Entries × value size | Fragment KiB | Encrypted | Receive/build peak MiB | Finalization peak MiB | Receive/build MiB/s | Finalization ms |
| --- | --- | --- | --- | --- | --- | --- |
| 100k × 256 B | 4 | no | 81.14 → 48.87 | 63.66 → 63.29 | 42.88 → 40.19 | 105.36 → 105.75 |
| 100k × 256 B | 4 | yes | 81.05 → 49.03 | 63.47 → 63.46 | 43.06 → 40.85 | 210.77 → 217.03 |
| 100k × 256 B | 64 | no | 81.10 → 49.22 | 63.53 → 63.47 | 43.98 → 41.66 | 104.98 → 104.50 |
| 100k × 256 B | 64 | yes | 81.10 → 49.22 | 63.53 → 63.47 | 43.57 → 41.09 | 212.38 → 211.99 |
| 64 × 512 KiB | 4 | no | 184.50 → 121.52 | 120.50 → 120.53 | 65.22 → 73.82 | 20.77 → 20.32 |
| 64 × 512 KiB | 4 | yes | 184.52 → 121.52 | 120.53 → 120.53 | 65.87 → 73.57 | 156.88 → 156.48 |
| 64 × 512 KiB | 64 | no | 184.52 → 121.58 | 120.52 → 120.53 | 65.54 → 74.33 | 20.52 → 20.16 |
| 64 × 512 KiB | 64 | yes | 184.52 → 121.58 | 120.53 → 120.53 | 65.81 → 75.29 | 157.10 → 156.42 |

Streaming removes full-request buffering during construction. A separate lazy
unit test submits over 10 MiB of small entries while bounding receive capacity
by four encoded entries; another submits a large fragment while bounding the
copied receive capacity by three processing windows. Large values still require
contiguous buffering.

For small entries, finalization becomes the streaming path's largest measured
phase, so reducing the builder/output overlap is a worthwhile separate follow-up.
For large values, receive/build remains slightly higher: the existing builder's
retained allocations also matter. This change intentionally does not optimize
either builder behavior. No fixed percentage reduction or exact heap bound is
implied by these measurements or by admission's heuristic reservation.
