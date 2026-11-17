# Transaction chunk streaming validation

## Reproduce the memory comparison

```sh
cargo test -p cloud_worker --features tikv/jemalloc --lib \
  measure_txn_chunk_streaming -- --ignored --nocapture --test-threads=1
```

The opt-in fixture is
[`streaming_bench.rs`](../../components/cloud_worker/src/txn_chunk/streaming_bench.rs).
It compares current streaming reception with a reproduction of the buffered
receive/checksum/build path from `106f3eb376`. Both use the same current builder,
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

The streaming receive/build phase includes current batch-level memory admission
and strict key-order validation. The buffered baseline retains its old
receive/build reservation logic. Both use an effectively unlimited memory
limiter, so this measures construction costs rather than admission under pressure.
Finalization calls `TxnChunkBuilder::finish` directly and retains the builder
through the output sample; it does not exercise the production finalization
reservation resize, builder drop, or output-charge reconciliation.

## Local diagnostic results

Measured at revision `e2efa6bdec` on 2026-11-17, on Linux x86-64 with an
Intel Xeon Gold 6240 CPU, `nightly-2026-01-30`, and the unoptimized test profile.
The benchmark passed all 16 scenarios. These are single diagnostic runs, not
production throughput targets; rerun an optimized build on representative
hardware before drawing latency or CPU conclusions. Each arrow means
**buffered → streaming**.

| Entries × value size | Fragment KiB | Encrypted | Receive/build peak MiB | Finalization peak MiB | Receive/build MiB/s | Finalization ms |
| --- | --- | --- | --- | --- | --- | --- |
| 100k × 256 B | 4 | no | 81.14 → 48.87 | 63.66 → 63.29 | 40.81 → 38.89 | 107.16 → 105.59 |
| 100k × 256 B | 4 | yes | 81.05 → 49.03 | 63.47 → 63.46 | 41.16 → 39.08 | 212.53 → 217.97 |
| 100k × 256 B | 64 | no | 81.10 → 49.22 | 63.53 → 63.47 | 41.74 → 41.23 | 109.77 → 106.11 |
| 100k × 256 B | 64 | yes | 81.10 → 49.22 | 63.53 → 63.47 | 41.89 → 41.16 | 214.13 → 213.01 |
| 64 × 512 KiB | 4 | no | 184.50 → 121.52 | 120.50 → 120.53 | 63.86 → 70.65 | 21.58 → 21.66 |
| 64 × 512 KiB | 4 | yes | 184.52 → 121.52 | 120.53 → 120.53 | 64.47 → 70.77 | 159.12 → 160.19 |
| 64 × 512 KiB | 64 | no | 184.52 → 121.58 | 120.52 → 120.53 | 64.54 → 73.51 | 21.19 → 22.06 |
| 64 × 512 KiB | 64 | yes | 184.52 → 121.58 | 120.53 → 120.53 | 65.09 → 73.54 | 158.62 → 158.30 |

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
