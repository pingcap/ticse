# OPUS: byte-split publish experiment

## Intent

前篇已使 `Common-Handle Integer Byte Split` 于 real `order_line` 得 `12 ranges / 0 empty / max_to_avg 1.119`。然彼时只计数，不 publish。今轮取最小可验之一着：不改 default，不开 production public spell，只令 selected-table playground 可用一枚 env flag，把 no-prepass byte ranges 直接喂入既有 bounded scan queue，写 Parquet 与 Iceberg metadata。

Business value 在此：若不付 Row-Key Split Plan 七十秒级 visible-key prepass，`order_line` publish body 是否足以胜 default，须由真实 packed backup 与 DFS write 回答；内存 helper 或 synthetic key 算术皆不能代答。

## Shape of the change

Playground 旧有三路：default shard-aligned、publish 内 row-key planning、以及 reusable row-key split plan。今添第四路，仍只由 env 明言：

```bash
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=4
```

其流如下：

```text
table/shard row-key bounds
  └─ byte_split_table_row_key_ranges(...)
       └─ shard-round interleave
            └─ existing bounded scan queue
                 └─ existing bounded Parquet/DFS write queue
```

Code shape 甚窄：

- `InitialDataFileScanTaskSource` 于 test build 下增 `ByteSplitRanges { ranges_per_shard }`。
- `initial_scan_tasks_from_byte_split_ranges` 复用 `initial_scan_tasks_from_shard_ranges`，故 byte ranges 与 row-key split plan 同享 shard-round task order。
- selected TPCC playground 互斥三种 split env：row-key publish planning、reused row-key plan、byte-split publish。
- playground 先作一次 no-prepass range derivation 以 print/assert chain coverage；publish path 自身亦由 same helper derive scan tasks。
- No production default changed；no new public production API changed。

## Playground teaching story

令 real TPCC300 `order_line` 于四 core / 十六 GiB cap 下 direct publish：

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=4 \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

起手可见三 shard 皆动，且未有七十秒 planning wait：

```text
Playground byte_split_publish_plan table=test.order_line ranges=12 ranges_per_shard=4 setup_elapsed_seconds=0.000054
Playground live_chunk table=test.order_line elapsed_seconds=23.152 part=2 shard=2 rows=500000 parquet_bytes=16338571 scan_decode_seconds=17.001 parquet_encode_seconds=6.109 dfs_write_seconds=0.041
Playground live_chunk table=test.order_line elapsed_seconds=23.691 part=0 shard=0 rows=500000 parquet_bytes=16273146 scan_decode_seconds=16.545 parquet_encode_seconds=7.103 dfs_write_seconds=0.040
Playground live_chunk table=test.order_line elapsed_seconds=24.527 part=1 shard=1 rows=500000 parquet_bytes=16339503 scan_decode_seconds=16.947 parquet_encode_seconds=7.536 dfs_write_seconds=0.041
```

Compact result：

```text
Playground table=test.order_line shards=3 parquet_files=186 rows=90016327 parquet_bytes=2940383306 max_file_rows=500000 max_file_bytes=16350754 elapsed_seconds=1107.009 timing_chunks=186 scan_decode_seconds_sum=3112.818 parquet_encode_seconds_sum=1077.658 dfs_write_seconds_sum=7.258 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/order_line/2/aace3995-034c-4f78-b0bf-383f322da45f/test/order_line/metadata/00000-cecc156a-ed18-44b9-ab62-fc92cfb4446d.metadata.json
Playground byte_split_publish table=test.order_line split_ranges=12 ranges_per_shard=4 setup_elapsed_seconds=0.000054 publish_plus_setup_seconds=1107.009

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 47 filtered out; finished in 1107.48s
```

与前量并置：

| mode | setup / plan s | publish body s | total s | ranges | files | rows | scan/decode sum s | encode sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| shard-aligned default | 0.000 | 1119.053 | 1119.053 | n/a | 181 | 90,016,327 | 3124.987 | 1115.533 |
| row-key split publish, 5M | 72.982 | 1086.881 | 1159.863 | 20 | 181 | 90,016,327 | 3031.683 | 1026.556 |
| row-key split publish, 10M | 73.013 | 1108.855 | 1181.868 | 11 | 181 | 90,016,327 | 3096.825 | 1002.809 |
| supplied reusable row-key plan, 5M | 71.739 | 1103.251 | 1174.990 | 20 | 181 | 90,016,327 | 3111.699 | 1065.639 |
| byte-split publish, 4 ranges/shard | 0.000054 | 1107.009 | 1107.009 | 12 | 186 | 90,016,327 | 3112.818 | 1077.658 |

故此实验胜 default `12.044s`，亦胜各 row-key split total；然其 body 仍慢于 5M row-key split body `20.128s`。所得甚明：no-prepass range map 值得继续，但单表 `order_line` 仍超 15min budget，本轮不可据此改 default。

## What changed

- Added a test-build-only `ByteSplitRanges` scan-task source for `PackedExportContext` publish internals.
- Added `publish_initial_table_under_with_byte_splits_for_playground(...)` as a crate-private, test-only context method.
- Reused the existing shard-round task interleaver for byte ranges, so first scan workers cover different shards.
- Added `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD` to the selected TPCC playground.
- Added playground output for byte-split plan setup and publish-plus-setup time.
- Added `Byte-Split Publish` to `TERMS.md`.

## Hardened behavior

No regular unit test was added. The new behavior is an opt-in performance experiment around a real MinIO packed backup and real DFS writes. Synthetic unit tests here would mostly feed invented bounds through a private helper and prove fixture arithmetic; that would risk tautological fixture coverage.

The existing ignored selected-table playground was extended instead. It shares the same real TPCC environment as prior publish probes, asserts byte split ranges chain-cover shard bounds before publish, then verifies the produced Iceberg metadata/manifest by reading it back and checking non-empty rows/files.

Test-hardening judgment: keep this as playground-only for now. It is not default behavior, and the real result is promising but not yet decisive enough for a public production switch.

## Validation

Correctness smoke after the code change:

```text
cargo test -p packed_to_iceberg --features testexport \
  playground_plan_table_row_key_splits_from_snapshot -- --nocapture

1 passed; 0 failed; 47 filtered out
```

Real capped validation is the selected-table command shown above. It exercised real `PackedExportContext` publish, wrote 186 Parquet data files plus Iceberg metadata/manifest objects to MinIO, loaded them back, and counted all `90,016,327` rows.

Formatting and lint:

```text
make format
make clippy
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
```

`make clippy` completed with existing workspace warnings outside `packed_to_iceberg`; the strict crate clippy completed without warnings from this crate.

## Boundary review

- Default publish remains shard-aligned; byte-split publish is not default.
- The only new I/O spell is crate-private and `#[cfg(test)]`, on `PackedExportContext` itself.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` is not `Clone` and is not wrapped in `Arc`.
- No `Dfs`, scanner, context I/O handle, or object writer type became a production API parameter.
- Byte split ranges remain in-memory facts derived from table/shard bounds; metadata/parquet/resolved table/report types remain descriptive facts.
- Bounded scan and bounded write queues remain unchanged.
- Caller ergonomics for production remain unchanged: normal publish is still one call; playground callers opt in with one env var.

## Obvious next delegated loop

Yes：用 byte-split publish 做 all-table budget playground measurement，或先在 selected `order_line` 上调 `ranges_per_shard` / tail scheduling，因本轮虽胜 default，单表仍约 `1107s`，未入 `15min` 目标。
