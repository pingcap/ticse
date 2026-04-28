# OPUS: shard-interleaved split publish

## Intent

前篇 Row-Key Split Publish 已可 opt-in，然 real `order_line` 首三 chunk 皆出 shard 0。其故在 scheduling：planner 先产 shard 0 all ranges，再产 shard 1，再产 shard 2；bounded scan queue 又以 static round-robin 分给三 worker，于是三 worker 起步皆取 shard 0 之不同 planned range。

今轮只易 task order，不易 public spell。调用者仍如此明言：

```rust
ctx.enable_publish_row_key_splits(5_000_000)?;
ctx.publish_initial_table_under(&resolved_table, warehouse_root).await?;
```

其 business value 是令 opt-in split publish 的 worker 起步覆盖多 shard，减少同 shard 争抢；且以真实 TPCC300 `order_line` 回证此 schedule 是否足以偿还 planning pass。

## Shape of the change

旧 order 如下：

```text
s0:r0, s0:r1, s0:r2, ... s1:r0, s1:r1, ... s2:r0, ...
          │ static round-robin to 3 workers
          ▼
worker0 starts s0, worker1 starts s0, worker2 starts s0
```

今将 plan ranges 先按 shard 分组，再作 shard round interleave：

```text
s0:r0, s1:r0, s2:r0, s0:r1, s1:r1, s2:r1, ...
          │ static round-robin to 3 workers
          ▼
worker0 starts s0, worker1 starts s1, worker2 starts s2
```

此为 `metadata.rs` 内 private scheduling helper；`PackedExportContext` 仍为唯一 real I/O public type。未增 API，未令 default publish 改走 split plan。

## Playground teaching story

令真实 TPCC300 `order_line` 于四 core、十六 GiB virtual memory 下再试 opt-in split publish：

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SPLIT_TARGET_ROWS=5000000 \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

首批 live chunks 既不复同聚 shard 0；约 96s 时三 shard 皆已出首 chunk：

```text
Playground live_chunk table=test.order_line elapsed_seconds=96.052 part=2 shard=2 rows=500000 parquet_bytes=16338571 scan_decode_seconds=16.297 parquet_encode_seconds=6.731 dfs_write_seconds=0.042
Playground live_chunk table=test.order_line elapsed_seconds=96.424 part=0 shard=1 rows=500000 parquet_bytes=16339503 scan_decode_seconds=15.741 parquet_encode_seconds=7.660 dfs_write_seconds=0.040
Playground live_chunk table=test.order_line elapsed_seconds=96.478 part=1 shard=0 rows=500000 parquet_bytes=16273146 scan_decode_seconds=16.258 parquet_encode_seconds=7.197 dfs_write_seconds=0.040
```

总表如下：

```text
Playground table=test.order_line shards=3 parquet_files=181 rows=90016327 parquet_bytes=2938423545 max_file_rows=500000 max_file_bytes=16350068 elapsed_seconds=1159.863 timing_chunks=181 scan_decode_seconds_sum=3031.683 parquet_encode_seconds_sum=1026.556 dfs_write_seconds_sum=7.257 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/order_line/2/375e1234-faba-4c3e-af84-b5614180b263/test/order_line/metadata/00000-530fb221-97db-48e2-a2db-b8c2a9e8bfd6.metadata.json
Playground split_publish table=test.order_line split_ranges=20 split_rows=90016327 split_target_rows=5000000 split_plan_elapsed_seconds=72.982
```

于是 body time 为 `1159.863 - 72.982 = 1086.881s`。与前篇量测并置：

| mode | plan s | total s | total minus plan s | rows | files | scan/decode sum s | encode sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| shard-aligned default | 0.000 | 1119.053 | 1119.053 | 90,016,327 | 181 | 3124.987 | 1115.533 |
| split publish, shard-grouped tasks | 74.685 | 1167.911 | 1093.226 | 90,016,327 | 181 | 3043.760 | 1015.697 |
| split publish, shard-interleaved tasks | 72.982 | 1159.863 | 1086.881 | 90,016,327 | 181 | 3031.683 | 1026.556 |

此改使 split body 又快约 6.3s，total 快约 8.0s；然计入 planning pass 后，仍较 shard-aligned default 慢约 40.8s。故 default 不可改。

## What changed

- `initial_scan_tasks_from_split_plan` no longer preserves shard-grouped planner output verbatim.
- Added `interleave_initial_scan_tasks_by_shard` to feed scan workers with shard-round task order.
- Added `Shard-Interleaved Split Publish` to `TERMS.md`.
- No public API, dependency, context clone/Arc, DFS/scanner parameter, or metadata data shape changed.

## Hardened behavior

No new regular test was added. The behavior is a scheduling/performance property under the real packed backup; a synthetic unit test over a private task-order helper would mostly prove a fixture order comes back in another fixture order, and would risk being a tautological fixture test. The existing split-publish correctness test still proves planned ranges can be published and read through manifest counts; this loop's new fact is covered by the required real playground output.

## Validation

Correctness smoke for split plan plus split publish stayed green:

```text
cargo test -p packed_to_iceberg --features testexport playground_plan_table_row_key_splits_from_snapshot -- --nocapture

test tests::playground_plan_table_row_key_splits_from_snapshot ... ok
```

Real selected-table TPCC300 opt-in split publish under the required cap completed:

```text
test tests::Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 46 filtered out; finished in 1160.32s
```

Formatting, lint, and function-size guard:

```text
make format
make clippy
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
packed_to_iceberg function length guard: ok
```

`make clippy` and strict crate clippy completed. Workspace still emits pre-existing warnings outside `packed_to_iceberg`; no warning arose from this crate.

## Boundary review

- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` remains neither `Clone` nor `Arc`-wrapped.
- No `Dfs`, `SnapshotKvScanner`, context I/O handle, or object writer type became a production API parameter.
- Split plan, report, metadata, Parquet descriptor, and resolved table types remain in-memory facts only.
- The scan queue and data-file write queue remain bounded.
- Caller ergonomics are unchanged: default publish is still one call; split publish is still explicit opt-in.
- Since real total time including planning is still slower than default, row-key split publish remains non-default.

## Next pressure

Obvious next loop: keep this path experimental and attack the planning cost itself, or run a bounded target-rows experiment (`10M` or larger) to see whether fewer planned ranges reduce reopen overhead without losing enough body parallelism to matter under the same four-core cap.
