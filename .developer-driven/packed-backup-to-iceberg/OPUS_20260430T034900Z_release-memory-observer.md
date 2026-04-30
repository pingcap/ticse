# OPUS: release playground process-memory observer

## Intent

Add a low-overhead memory view to the real TPCC publish playground before changing publish behavior. The caller-visible change is diagnostic only: every live chunk and table summary now carries the Linux `/proc/self/status` fields that explain a `ulimit -v` failure.

The emitted fields are:

- `rss_kib`: current resident memory.
- `hwm_kib`: resident high-water mark.
- `vmsize_kib`: current virtual address space.
- `vmpeak_kib`: virtual-address high-water mark.

This keeps production defaults and APIs unchanged. The observation lives in the test playground output, so `PackedExportContext` remains the only public real-I/O type and no DFS/scanner/context I/O type is exposed.

## Interface

A live chunk line now looks like this:

```text
Playground live_chunk table=test.customer ... rows=330000 parquet_bytes=163799698 ... rss_kib=8067588 hwm_kib=9753356 vmsize_kib=16460928 vmpeak_kib=16460928
```

A table summary carries the same fields:

```text
Playground table=test.customer shards=4 parquet_files=29 rows=9000000 parquet_bytes=4467201176 ... rss_kib=2806108 hwm_kib=9753356 vmsize_kib=16469120 vmpeak_kib=16469120 metadata=s3://...
```

Thus a release run that aborts before the all-table summary can still show whether the process is out of resident memory or out of virtual address space.

## Critical command

```bash
timeout 16m bash -lc 'ulimit -v 16777216; export PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=5 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=5 CARGO_BUILD_JOBS=10; SECONDS=0; taskset -c 0-9 cargo test --release -p packed_to_iceberg --features testexport Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report -- --ignored --nocapture --test-threads=1; status=$?; echo WALL_CLOCK_SECONDS=$SECONDS; echo COMMAND_EXIT=$status; exit $status'
```

Raw log: `/tmp/packed_to_iceberg_all_tpcc300_release_16g_memory_observer_20260430T033823Z.log`.

## Result

The run still failed under the original 16 GiB virtual-memory cap:

```text
memory allocation of 33242 bytes failed
WALL_CLOCK_SECONDS=498
COMMAND_EXIT=101
```

It reached farther than the previous 16 GiB run: `test.customer` completed, then `history`, `orders`, `new_order`, and `warehouse` completed. The abort happened when `test.stock` started, before any stock chunk completed.

Rows completed before abort: `29,803,300`.

## Memory verdict

The failure is now visibly tied to virtual address space, not current RSS.

| table | completed chunks | rows | parquet bytes | max observed `rss_kib` | `hwm_kib` | max observed `vmsize_kib` / `vmpeak_kib` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `test.district` | 8 | 3,000 | 281,951 | 1,397,176 | 1,397,176 | 1,763,920 |
| `test.item` | 1 | 100,000 | 7,540,830 | 5,057,612 | 5,592,916 | 7,381,632 |
| `test.customer` | 29 | 9,000,000 | 4,467,201,176 | 8,963,572 | 9,753,356 | 16,469,120 |
| `test.history` | 19 | 9,000,000 | 195,480,081 | 4,251,608 | 9,753,356 | 16,510,080 |
| `test.orders` | 19 | 9,000,000 | 25,540,610 | 2,736,748 | 9,753,356 | 16,510,080 |
| `test.new_order` | 9 | 2,700,000 | 434,415 | 799,324 | 9,753,356 | 16,510,080 |
| `test.warehouse` | 1 | 300 | 29,763 | 1,745,920 | 9,753,356 | 16,510,080 |

After `customer`, current RSS had fallen to about `2.8 GiB`, but current virtual size remained about `15.7 GiB`. After later narrow tables, RSS was still low, yet `vmsize_kib` stayed at `16,510,080`, close enough to the `16,777,216 KiB` cap that `stock` could fail on a small allocation.

The immediate object to cut is therefore the wide-table peak virtual footprint created by `customer` chunks and retained by the process afterward. This is stronger evidence than a worker-count search: the allocator/process virtual high-water remains near the cap even after large chunk buffers are logically gone.

## Other validation

```bash
make format
```

Completed.

```bash
make clippy
```

Completed for the workspace. It reported pre-existing deprecation warnings in unrelated crates; `packed_to_iceberg` produced no new warning.

```bash
cargo test -p packed_to_iceberg --features testexport playground_publish_initial_iceberg_table_to_s3_dfs -- --nocapture
```

Passed: `1 passed; 0 failed; 51 filtered out`.

## Test hardening decision

No new regular test was added. This loop changed only ignored real playground observability. A synthetic parser test for fixed `/proc/self/status` text would mostly prove that the same fixture text is parsed back, so it would be low value compared with the release playground validation.

## Boundary review

- No new dependency was added.
- Production publish defaults did not change.
- Byte-split publish and concurrency knobs remain playground opt-in.
- `PackedExportContext` was not cloned or wrapped in `Arc`.
- Real I/O still goes through `PackedExportContext`; the memory sampler only reads the current process status in ignored tests.
- No public production API was broadened.

## Next bottleneck

The next memory loop should cut the wide-table chunk peak or make the process return that peak before moving to `stock`. A narrow proof would be a playground-only row-chunk cap for `customer` under the same 5 scan + 5 write shape, followed by the same 16 GiB all-table run to see whether `vmpeak_kib` stays safely below the cap.
