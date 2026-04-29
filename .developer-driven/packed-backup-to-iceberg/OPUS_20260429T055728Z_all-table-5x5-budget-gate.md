# OPUS: all-table 5x5 publish proves the remaining TPCC300 budget gate

## Intent

This loop asks the exact all-table proof left by the previous `stock` measurement: with ten CPU cores, 16 GiB virtual memory, byte-split publish set to eight ranges per shard, and playground publish concurrency set to five scan workers plus five Parquet/write workers, can the real TPCC300 business-table export finish within 900 seconds?

No production behavior changes are needed for that question. The value of the loop is the capped real playground measurement. Byte-split publish and the 5x5 worker shape remain explicit playground choices, not defaults.

## Playground teaching story

Let us run the all-business-table playground against the real MinIO packed backup under the same resource caps used by the prior selected-table measurement:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=5 \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=5 \
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report \
  -- --ignored --nocapture --test-threads=1
```

Each table confirmed the same playground-only worker limits:

```text
Playground publish_concurrency table=test.stock scan_workers=5 write_workers=5 max_workers_per_stage=10
Playground publish_concurrency_result table=test.stock scan_workers=5 write_workers=5
Playground publish_concurrency table=test.order_line scan_workers=5 write_workers=5 max_workers_per_stage=10
Playground publish_concurrency_result table=test.order_line scan_workers=5 write_workers=5
```

The run exported all nine TPCC business tables, but it did not meet the fifteen-minute budget:

```text
Playground tpcc300 all-table parquet export: exported_tables=9 target_tables=9 rows=149819627 parquet_files=347 parquet_bytes=16820071987 elapsed_seconds=1295.853 budget_seconds=900 budget_met=false slowest_table=test.order_line slowest_seconds=641.884 warehouse_root=tmp/packed-to-iceberg-playground/all-tpcc/2/f0ea7bc7-d5a3-486d-8515-07cfd9f38621

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 47 filtered out; finished in 1296.31s
```

The compact table facts show the new blocker clearly. The earlier `stock` improvement holds in the all-table run (`342.314s`, close to the selected-table `335.167s`), but `order_line` then adds `641.884s` and pushes the total to `1295.853s`.

| table | split ranges | shards | rows | parquet files | parquet bytes | elapsed s | scan/decode sum s | encode sum s | DFS write sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `test.district` | 8 | 1 | 3,000 | 8 | 281,951 | 0.100 | 0.160 | 0.144 | 0.019 |
| `test.item` | 8 | 1 | 100,000 | 1 | 7,540,830 | 4.402 | 3.324 | 1.034 | 0.023 |
| `test.customer` | 32 | 4 | 9,000,000 | 29 | 4,467,201,176 | 134.771 | 563.480 | 365.007 | 10.238 |
| `test.history` | 8 | 1 | 9,000,000 | 19 | 195,480,081 | 71.109 | 203.179 | 74.355 | 0.534 |
| `test.orders` | 8 | 1 | 9,000,000 | 19 | 25,540,610 | 84.634 | 230.737 | 39.408 | 0.139 |
| `test.new_order` | 8 | 1 | 2,700,000 | 9 | 434,415 | 13.832 | 37.647 | 4.254 | 0.028 |
| `test.warehouse` | 8 | 1 | 300 | 1 | 29,763 | 0.048 | 0.013 | 0.010 | 0.003 |
| `test.stock` | 56 | 7 | 30,000,000 | 74 | 9,182,249,527 | 342.314 | 1,395.207 | 1,143.563 | 22.203 |
| `test.order_line` | 24 | 3 | 90,016,327 | 187 | 2,941,313,634 | 641.884 | 2,868.136 | 876.712 | 7.900 |

Before `order_line`, the other eight tables take about `653.969s`. To satisfy the 900 second all-table target without overlapping whole-table publishes, the final table would need to fit in the remaining `246.031s`; it actually takes `641.884s`. This is a budget gate rather than a correctness failure: the export path completed all tables and wrote/read the Iceberg metadata artifacts, but the reported `budget_met=false` is the caller-visible result for the target.

## Validation

The command above ran with:

- CPU cap: `taskset -c 0-9`
- virtual memory cap: `ulimit -v 16777216`
- byte-split publish: `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8`
- publish workers: `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=5` and `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=5`

The ignored playground returned process status `0` and `test result: ok`, while its own all-table budget report returned `budget_met=false` at `1295.853s`.

No Rust files changed in this loop, so `make format` and `make clippy` were skipped.

## Hardening decision

No behavior was hardened into regular tests. This loop measured a real packed backup under resource caps; a normal unit test would either freeze machine-dependent timing or merely echo the playground environment variables. The ignored all-table playground remains the correct verification seam because it exercises `PackedExportContext`, snapshot scanning, MinIO reads, Parquet writes, DFS publication, Iceberg metadata/manifest writeback, and the budget report.

## Boundary review

- Byte-split publish remains playground-only and opt-in.
- The 5x5 publish concurrency remains playground-only and opt-in.
- Neither byte-split publish nor 5x5 concurrency was made default.
- No public API was added or changed.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a normal production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- No dependency was added.
- `TERMS.md` already defines the terms used here, including Byte-Split Publish, Playground Publish Concurrency, TPCC Stock Table, and TPCC Order Line Table; no glossary update was needed.

## Obvious next delegated loop

Yes. The next smallest useful loop is to focus on `test.order_line` under the same ten-core and 16 GiB caps, because the all-table run now completes every table but misses the budget by `395.853s`, with `order_line` alone taking `641.884s`.
