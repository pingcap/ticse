# OPUS: all-table byte-split 8 measurement reaches the orders gate

## Intent

The caller-visible question for this loop is whether the latest `history` int-handle byte-split improvement moves the real TPCC300 all-business-table budget gate under the same resource cap: ten CPU cores, 16 GiB virtual memory, and playground-only byte-split publish with eight ranges per shard.

No production behavior changes are needed to answer that question. The loop uses the existing ignored all-table playground and keeps byte-split publish opt-in rather than default.

## Playground teaching story

Let us ask the real MinIO TPCC300 packed backup to export every TPCC business table until either the fifteen-minute proof succeeds or the budget gate can prove that the remaining sequential plan cannot fit:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 \
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report \
  -- --ignored --nocapture --test-threads=1
```

The run did not reach all nine tables. It completed five tables and then stopped at the budget proof gate:

```text
Playground budget proof: exported_tables=5 remaining_tables=4 elapsed_seconds=529.754 budget_seconds=900 slowest_table=test.orders
Playground tpcc300 all-table parquet export: exported_tables=5 target_tables=9 rows=27103000 parquet_files=68 parquet_bytes=4695990994 elapsed_seconds=529.754 budget_seconds=900 budget_met=false slowest_table=test.orders slowest_seconds=226.654 warehouse_root=tmp/packed-to-iceberg-playground/all-tpcc/2/23a06c0a-0bd6-43cb-b6a7-9e5ffa16f08b

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 47 filtered out; finished in 530.17s
```

Compact table facts before the gate:

| table | split ranges | shards | rows | parquet files | parquet bytes | elapsed s | scan/decode sum s | encode sum s | DFS write sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `test.district` | 1 | 1 | 3,000 | 1 | 251,965 | 0.190 | 0.098 | 0.067 | 0.005 |
| `test.item` | 8 | 1 | 100,000 | 1 | 7,540,830 | 5.522 | 4.471 | 1.009 | 0.021 |
| `test.customer` | 32 | 4 | 9,000,000 | 29 | 4,467,201,176 | 202.517 | 532.898 | 339.054 | 10.332 |
| `test.history` | 8 | 1 | 9,000,000 | 19 | 195,480,081 | 93.453 | 202.103 | 71.890 | 0.515 |
| `test.orders` | 1 | 1 | 9,000,000 | 18 | 25,516,942 | 226.654 | 224.480 | 38.559 | 0.132 |

The `history` change did move the all-table gate forward. In the previous ten-core byte-split run, the gate stopped after four tables with `history` as the slowest table at `208.283s`. This run exported `history` in `93.453s`, then proceeded to `orders` and stopped after that table.

The new blocker is `test.orders`. Under the current no-prepass byte-split publish plan it still has one split range, so its `224.480s` of scan/decode work is almost serialized behind a single scan task. The budget gate fires after `orders` completes because five tables have already consumed `529.754s`; with four tables still remaining, the observed sequential all-table plan cannot prove a finish under `900s`.

## Hardening decision

No behavior was hardened into regular tests. This loop is a real capped performance measurement, not a code change. A unit test that freezes `529.754s` or `226.654s` would be brittle and machine-dependent, while a synthetic assertion that the environment variable is accepted would not validate the export budget.

The ignored all-table playground remains the right verification seam for this fact because it exercises `PackedExportContext`, real packed snapshot reads through MinIO/S3, bounded scan/decode, Parquet write, DFS/object-store publication, Iceberg metadata/manifest artifacts, and the budget gate under the caller's CPU and memory cap.

## Validation

The command above ran with `taskset -c 0-9` and `ulimit -v 16777216`. It returned `ok` from the ignored playground, with `budget_met=false` after five exported tables. The compact result is the budget proof shown above.

No Rust files changed, so `make format` and `make clippy` were skipped.

## Boundary review

- Byte-split publish remains playground-only and opt-in.
- Default publish remains unchanged.
- No public API was added or changed.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- No dependency was added.
- `TERMS.md` already defines the terms needed for this measurement, so no glossary update was needed.

## Obvious next delegated loop

Yes. The next smallest useful loop is to focus on `test.orders`, because the all-table measurement now shows it as the slowest blocker and shows that the current byte-split publish plan gives it only one split range.
