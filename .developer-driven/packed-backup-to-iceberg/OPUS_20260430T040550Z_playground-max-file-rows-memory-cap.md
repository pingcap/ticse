# OPUS: playground max-file-rows memory cap

## Intent

The previous release run showed that the process was not failing because current RSS stayed high. It failed because the wide `customer` chunks pushed virtual address space close to the `ulimit -v` ceiling, and that virtual address space stayed reserved when later tables began.

This loop adds one caller-visible playground control:

```bash
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_MAX_FILE_ROWS=200000
```

The knob lowers the row bound for each streamed Parquet data file in ignored real playground tests. It does not change the production default of `500000` rows per file, and it cannot raise the playground row bound above that default.

## Interface

A playground run now announces the opt-in cap before each table publish:

```text
Playground publish_max_file_rows table=test.customer max_file_rows=200000 default_max_file_rows=500000
```

The usual table report then shows the actual largest file:

```text
Playground table=test.customer ... parquet_files=57 rows=9000000 ... max_file_rows=200000 ... vmsize_kib=12899524 vmpeak_kib=12899524 ...
```

Thus the caller can keep the existing byte-split and worker shape, while bounding each wide row chunk more tightly.

## Teaching loop

Let us cap the in-memory chunk at two rows in a tiny snapshot-backed publish. Three visible rows must become two Parquet files rather than one:

```rust
fixture
    .ctx
    .set_playground_initial_data_file_row_limit(2)
    .unwrap();
let facts = fixture.publish_orders_under("warehouse/max-file-rows");
```

The manifest and publish report both show the cap taking effect:

```text
manifest record counts: [2, 1]
publish report row counts: [2, 1]
```

That is the same private seam the real playground env var uses; the public production export surface remains unchanged.

## Critical command

```bash
timeout 16m bash -lc 'ulimit -v 16777216; export PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=5 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=5 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_MAX_FILE_ROWS=200000 CARGO_BUILD_JOBS=10; SECONDS=0; taskset -c 0-9 cargo test --release -p packed_to_iceberg --features testexport Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report -- --ignored --nocapture --test-threads=1; status=$?; echo WALL_CLOCK_SECONDS=$SECONDS; echo COMMAND_EXIT=$status; exit $status'
```

Raw log: `/tmp/packed_to_iceberg_all_tpcc300_release_16g_max_file_rows_200k_20260430T035514Z.log`.

## Result

The 16 GiB all-table run passed.

```text
Playground tpcc300 all-table parquet export: exported_tables=9 target_tables=9 rows=149819627 parquet_files=812 parquet_bytes=17078572654 elapsed_seconds=88.352 budget_seconds=900 budget_met=true slowest_table=test.stock slowest_seconds=34.901 rss_kib=1895228 hwm_kib=9037976 vmsize_kib=14386420 vmpeak_kib=14386420 warehouse_root=tmp/packed-to-iceberg-playground/all-tpcc/2/a76a66e7-f6e1-4f0f-87a4-0107f4581e03
WALL_CLOCK_SECONDS=397
COMMAND_EXIT=0
```

The test workload stayed far inside the 15 minute budget. The wall clock includes release compile/link time; the playground's own elapsed time was `88.352s`.

## Memory verdict

The row cap cut the wide-table virtual peak enough to stay below `ulimit -v`.

| table | parquet files | rows | max file rows | elapsed seconds | `hwm_kib` | `vmsize_kib` / `vmpeak_kib` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `test.customer` | 57 | 9,000,000 | 200,000 | 13.740 | 9,037,976 | 12,899,524 |
| `test.stock` | 173 | 30,000,000 | 200,000 | 34.901 | 9,037,976 | 14,140,612 |
| `test.order_line` | 461 | 90,016,327 | 200,000 | 28.588 | 9,037,976 | 14,386,420 |
| all tables | 812 | 149,819,627 | 200,000 | 88.352 | 9,037,976 | 14,386,420 |

The previous `customer` peak was about `16,469,120 KiB`, close to the `16,777,216 KiB` cap. With `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_MAX_FILE_ROWS=200000`, `customer` ended at `12,899,524 KiB`, and the whole run ended at `14,386,420 KiB`, leaving roughly `2.3 GiB` of virtual-address headroom.

## Other validation

```bash
cargo test -p packed_to_iceberg --features testexport playground_publish_max_file_rows_caps_snapshot_chunks -- --nocapture
```

Passed: `1 passed; 0 failed; 52 filtered out`.

```bash
make format
```

Completed.

```bash
make clippy
```

Completed. The workspace still reports existing deprecation warnings outside `packed_to_iceberg`; this change introduced no `packed_to_iceberg` clippy warning.

A small guard script also found no function over 100 lines in the touched `packed_to_iceberg` files.

## Test hardening decision

One regular test was kept: `playground_publish_max_file_rows_caps_snapshot_chunks`.

It is not an addition-only parser test and not a tautological fixture test. It builds a real snapshot-backed `orders` fixture, publishes through `PackedExportContext`, and checks that the manifest plus report split three rows into `[2, 1]` when the playground row limit is `2`. Removing or ignoring the row limit makes the test fail.

## Boundary review

- No dependency was added.
- Production defaults did not change: the normal row limit remains `500000`.
- The new env var exists only in ignored playground/test code.
- Byte-split publish, table overlap, and worker counts remain opt-in.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not cloned and was not wrapped in `Arc`.
- DFS/scanner/context I/O types were not exposed as production API parameters.
- Metadata, Parquet, resolved-table, and report types remain in-memory facts.

## Next bottleneck

The immediate memory blocker is cleared for the current 16 GiB, 10-core, 5 scan + 5 write, byte-split playground shape. The next bottleneck is no longer worker enumeration; it is deciding whether a bounded data-file row limit should become a narrow production opt-in configuration, or remain a playground-only proof until a larger packed backup shows the same virtual-memory pressure.
