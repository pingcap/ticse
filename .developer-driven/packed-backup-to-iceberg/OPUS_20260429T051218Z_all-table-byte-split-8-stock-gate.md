# OPUS: all-table byte-split 8 measurement reaches the stock gate

## Intent

This loop asks exactly the caller-visible budget question left by the previous `orders` fix: with playground-only byte-split publish set to eight ranges per shard, can the real TPCC300 all-business-table export finish under ten CPU cores, 16 GiB virtual memory, and the 900 second playground budget?

No production behavior changes are needed to answer this. The value of the loop is the real capped measurement: either the playground proves the end-to-end target, or it names the next table that prevents the proof.

## Playground teaching story

Let us export the real MinIO TPCC300 business tables through the existing ignored playground, keeping byte-split publish explicitly opt-in:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 \
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report \
  -- --ignored --nocapture --test-threads=1
```

The run did not prove the 900 second target. It exported eight of the nine TPCC business tables, then the budget gate stopped before the last table in the playground order (`test.order_line`):

```text
Playground budget proof: exported_tables=8 remaining_tables=1 elapsed_seconds=940.545 budget_seconds=900 slowest_table=test.stock
Playground tpcc300 all-table parquet export: exported_tables=8 target_tables=9 rows=59803300 parquet_files=160 parquet_bytes=13878758353 elapsed_seconds=940.545 budget_seconds=900 budget_met=false slowest_table=test.stock slowest_seconds=503.837 warehouse_root=tmp/packed-to-iceberg-playground/all-tpcc/2/5b6d467c-aa0e-4070-91b7-76e5acaf5ee3

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 47 filtered out; finished in 941.01s
```

The compact table facts show that `orders` is no longer the gate. It now receives eight split ranges and finishes in `110.159s`, while `stock` dominates wall time:

| table | split ranges | shards | rows | parquet files | parquet bytes | elapsed s | scan/decode sum s | encode sum s | DFS write sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `test.district` | 8 | 1 | 3,000 | 8 | 281,951 | 0.097 | 0.116 | 0.088 | 0.019 |
| `test.item` | 8 | 1 | 100,000 | 1 | 7,540,830 | 5.333 | 4.276 | 1.016 | 0.021 |
| `test.customer` | 32 | 4 | 9,000,000 | 29 | 4,467,201,176 | 204.310 | 536.556 | 341.177 | 10.342 |
| `test.history` | 8 | 1 | 9,000,000 | 19 | 195,480,081 | 96.436 | 208.872 | 71.879 | 0.525 |
| `test.orders` | 8 | 1 | 9,000,000 | 19 | 25,540,610 | 110.159 | 231.949 | 38.551 | 0.129 |
| `test.new_order` | 8 | 1 | 2,700,000 | 9 | 434,415 | 18.096 | 37.954 | 3.958 | 0.028 |
| `test.warehouse` | 8 | 1 | 300 | 1 | 29,763 | 0.041 | 0.008 | 0.009 | 0.003 |
| `test.stock` | 56 | 7 | 30,000,000 | 74 | 9,182,249,527 | 503.837 | 1,341.261 | 1,110.956 | 20.517 |

The important lesson is different from the previous `orders` gate. `stock` already has scan-worker coverage from byte-split publish: seven shards times eight ranges gives `56` scan ranges. The remaining wall time is the cost of a wide 30,000,000-row table: about `9.18 GiB` of Parquet payload, high scan/decode work, and high Parquet encode work. Since elapsed time is already `940.545s` before `order_line` starts, the all-table target still lacks proof even if the final table were free.

## Validation

The command above ran under `taskset -c 0-9` and `ulimit -v 16777216`. The ignored playground returned `ok`, and its own budget report returned `budget_met=false` after eight exported tables.

The new budget gate is:

```text
exported_tables=8
remaining_tables=1
elapsed_seconds=940.545
budget_seconds=900
slowest_table=test.stock
slowest_seconds=503.837
```

No Rust files changed in this loop, so `make format` and `make clippy` were skipped.

## Hardening decision

No behavior was hardened into regular tests. This loop is a real capped performance measurement, not a semantic code change. Freezing `940.545s` or `503.837s` in a normal test would be machine-dependent, while a synthetic unit test would not validate the real packed snapshot, S3 reads, Parquet writing, DFS publication, or the budget gate.

The ignored all-table playground remains the correct seam for this fact because it exercises the full caller-visible export path through `PackedExportContext` and the real MinIO packed backup.

## Boundary review

- Byte-split publish remains playground-only and opt-in.
- Byte-split publish was not made default.
- No public API was added or changed.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- No dependency was added.
- `TERMS.md` already contains the terms needed for this measurement, including `Byte-Split Publish` and `TPCC Stock Table`, so no glossary update was needed.

## Obvious next delegated loop

Yes. The next smallest useful loop is to focus on `test.stock`, because the all-table measurement now shows it as the slowest table and as the reason the run exceeds the 900 second budget before `test.order_line` begins.
