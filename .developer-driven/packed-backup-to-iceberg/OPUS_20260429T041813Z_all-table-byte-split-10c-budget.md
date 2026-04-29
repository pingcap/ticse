# OPUS: all-table byte-split budget check on ten cores

## Intent

The caller-visible question for this loop is simple: with the CPU budget raised to ten cores, can the current best playground-only byte-split setting publish every TPCC300 business table as Parquet-backed Iceberg within the fifteen-minute budget?

No production behavior changes are needed to ask that question. The all-table playground already reads `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD`, so this loop uses the existing opt-in byte-split publish seam and keeps the default publish path unchanged.

## Playground teaching story

Let us ask the real TPCC300 packed backup to export all TPCC business tables, while letting the playground split each shard into up to eight byte ranges before the dynamic scan task queue sees the work:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 \
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report \
  -- --ignored --nocapture --test-threads=1
```

The run did use byte-split publish for each exported table. One-shard tables stayed as one scan range; `test.customer` became `32` scan ranges across its four shards:

```text
Playground byte_split_publish table=test.district split_ranges=1 ranges_per_shard=8 setup_elapsed_seconds=0.000037 publish_plus_setup_seconds=0.205
Playground byte_split_publish table=test.item split_ranges=1 ranges_per_shard=8 setup_elapsed_seconds=0.000023 publish_plus_setup_seconds=3.116
Playground byte_split_publish table=test.customer split_ranges=32 ranges_per_shard=8 setup_elapsed_seconds=0.000087 publish_plus_setup_seconds=201.759
Playground byte_split_publish table=test.history split_ranges=1 ranges_per_shard=8 setup_elapsed_seconds=0.000023 publish_plus_setup_seconds=208.283
```

Compact table facts before the budget gate stopped the run:

| table | shards | rows | parquet files | parquet bytes | elapsed s | scan/decode sum s | encode sum s | DFS write sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `test.district` | 1 | 3,000 | 1 | 251,965 | 0.205 | 0.111 | 0.068 | 0.004 |
| `test.item` | 1 | 100,000 | 1 | 7,540,830 | 3.116 | 2.011 | 1.059 | 0.021 |
| `test.customer` | 4 | 9,000,000 | 29 | 4,467,201,176 | 201.759 | 532.770 | 341.501 | 10.049 |
| `test.history` | 1 | 9,000,000 | 18 | 195,362,414 | 208.283 | 204.281 | 71.246 | 0.496 |

The playground then proved the fifteen-minute target cannot be met by continuing this exact sequential all-table plan:

```text
Playground budget proof: exported_tables=4 remaining_tables=5 elapsed_seconds=414.262 budget_seconds=900 slowest_table=test.history
Playground tpcc300 all-table parquet export: exported_tables=4 target_tables=9 rows=18103000 parquet_files=49 parquet_bytes=4670356385 elapsed_seconds=414.262 budget_seconds=900 budget_met=false slowest_table=test.history slowest_seconds=208.283 warehouse_root=tmp/packed-to-iceberg-playground/all-tpcc/2/264181bc-faf4-438b-affa-708b5fae37b4

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 47 filtered out; finished in 414.72s
```

The gate fires only after a table completes. At that point the observed average was about `103.566s/table`; five remaining tables would project the total past `900s`. The concrete result is therefore not a crash or resource cap failure. It is a budget proof: ten cores plus playground byte-split `8` improves the earlier all-table proof, but still does not satisfy the fifteen-minute goal for all nine TPCC business tables.

## Hardening decision

No behavior was hardened into regular tests. This loop measured a real MinIO packed backup under a resource cap and did not add production behavior. A synthetic test for this result would either freeze a performance number that should keep changing, or merely prove that the playground accepted the environment variable.

The existing ignored playground remains the right verification seam because it exercises `PackedExportContext`, snapshot scanning, MinIO reads and writes, Parquet encoding, Iceberg metadata/manifest writeback and readback, and the budget gate.

## Validation

The command above completed under `taskset -c 0-9` and `ulimit -v 16777216`. It returned `ok` after exporting four tables and stopping at the budget gate with `budget_met=false`.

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
- `TERMS.md` already defines Byte-Split Publish and Dynamic Scan Task Queue, so no glossary update was needed.

## Obvious next delegated loop

Yes. The next smallest useful loop is to measure or enable a caller-visible playground path that can address the now-visible blocker: `history` is single-shard and cannot benefit from the current shard byte-split plan, so ten cores sit mostly idle while it exports. A narrow next loop should focus on splitting or parallelizing that one-shard table without making byte-split publish the default.
