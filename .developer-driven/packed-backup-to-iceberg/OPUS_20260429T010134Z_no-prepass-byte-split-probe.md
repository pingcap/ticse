# OPUS: no-prepass byte split probe

## Intent

前篇云：Row-Key Split Plan 若先扫 visible row keys，publish body 稍快，而 setup 常七十余秒，合计仍不胜 default。今轮不急改 default，先验一更小之术：只据 table+shard 既有 key bounds 作 `Lexicographic Byte Split`，不以 visible row keys 定 split point；然后以 real `order_line` probe 计各 range row count，观其安全与均否。

此术之 business value，在于先量风险：若 no-prepass range map 自身可 chain 覆盖原 bounds，且 row count 不太偏，后续方可考虑以之 publish；若偏斜甚，则勿贸然使之成 export path。

## Shape of the change

新增一段 crate-private, in-memory helper：

```rust
let table_range = TableRowKeyRange::new(ctx.keyspace_id(), table.table_info.id);
let shard_ranges = ctx.shard_scan_ranges(&table_range);
let split_ranges = byte_split_table_row_key_ranges(&shard_ranges, 4)?;
```

其法甚朴：对每个 shard-bounded half-open range，取 start/end 之 common prefix，再在首个 differing byte 间择至多 `ranges_per_shard - 1` 个 byte-order split point。若某 shard bound 无可安插之 byte，则保留一整段。产物只含 `start_key` / `end_key`；不含 row_count，亦不作 I/O。

Playground 再以 real scanner 计数，且先 assert：每 shard 至少一段、首段 start 等于 shard start、末段 end 等于 shard end、段段 `start < end`、相邻段首尾相承。于是安全性与 row count 分离：split 生成无 prepass；probe 计数只为学习。

## Playground teaching story

令 `order_line` 取每 shard 至多四段，在四 core / 十六 GiB cap 下运行：

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
PACKED_TO_ICEBERG_PLAYGROUND_BYTE_RANGES_PER_SHARD=4 \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_probe_real_tpcc300_selected_table_byte_splits \
  -- --ignored --nocapture --test-threads=1
```

Compact result：

```text
Playground byte_split_probe table=test.order_line ranges=9 target_ranges_per_shard=4 rows=90016327 min_range_rows=0 max_range_rows=32391148 empty_ranges=3 max_to_avg=3.239 elapsed_seconds=91.320
Playground byte_split_range table=test.order_line shard=0 split=0 rows=0 ...
Playground byte_split_range table=test.order_line shard=0 split=1 rows=0 ...
Playground byte_split_range table=test.order_line shard=0 split=2 rows=0 ...
Playground byte_split_range table=test.order_line shard=0 split=3 rows=32391148 ...
Playground byte_split_range table=test.order_line shard=1 split=0 rows=7516163 ...
Playground byte_split_range table=test.order_line shard=1 split=1 rows=7802607 ...
Playground byte_split_range table=test.order_line shard=1 split=2 rows=7801428 ...
Playground byte_split_range table=test.order_line shard=1 split=3 rows=7875998 ...
Playground byte_split_range table=test.order_line shard=2 split=0 rows=26628983 ...

test result: ok. 1 passed; finished in 91.75s
```

所学有三：

| shard | splits | rows by split | note |
| ---: | ---: | --- | --- |
| 0 | 4 | `0, 0, 0, 32,391,148` | safe but front-loaded empty byte bands |
| 1 | 4 | `7,516,163, 7,802,607, 7,801,428, 7,875,998` | acceptably even |
| 2 | 1 | `26,628,983` | no safe first-byte split found by this simple rule |

Total row count again equals `90,016,327`, so the ranges cover the table rows without overlap/gap for this fixture. Yet imbalance is material: three empty ranges, one range at `32.39M`, one unsplit range at `26.63M`. Thus this naive byte split is safe enough to study, but not yet convincing as direct publish input for beating default.

## What changed

- Added crate-private `PackedExportByteSplitRange` and `byte_split_table_row_key_ranges(...)`.
- Added ignored real playground `Playground_probe_real_tpcc300_selected_table_byte_splits`.
- The playground counts rows with a bounded three-worker probe over the generated ranges and prints min/max/empty/imbalance facts.
- Split generation is independent from row counting: no visible-key prepass is used to choose split points.
- Refactored the selected-TPCC playground helper into smaller helper functions so `components/packed_to_iceberg` keeps every function under 100 lines.
- Added `Lexicographic Byte Split` to `TERMS.md`.

## Hardened behavior

No regular test was crystallized. The new case is an ignored real-data Playground/probe, not a unit-hardening case.

Test-hardening judgment: keep the ignored probe. It is not an addition-only synthetic test because it uses the real TPCC300 packed backup and fails if the generated ranges cease to chain-cover shard bounds or cease to count the known `order_line` rows. It is not a happy-path single-point test because it exercises bound splitting, shard-chain assertions, scanner counting, and real row-total validation together. It is not tautological: expected row total comes from the known fixture, not from the generated ranges.

A small synthetic unit for the byte arithmetic was deliberately not added; such a case would mostly echo chosen byte fixtures and risk tautological coverage. The real probe is the useful artifact for this loop.

## Validation

Real capped probe shown above completed under `taskset -c 0-3` plus `ulimit -v 16777216`.

Existing split/publish smoke stayed green:

```text
cargo test -p packed_to_iceberg --features testexport \
  playground_plan_table_row_key_splits_from_snapshot -- --nocapture

1 passed; 0 failed
```

Formatting, lint, strict crate lint, and local size guard:

```text
make format
make clippy
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
packed_to_iceberg function length guard: ok
```

`make clippy` completed; workspace still emits pre-existing warnings outside `packed_to_iceberg`. The strict crate clippy command completed without a warning from this crate.

## Boundary review

- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` remains neither `Clone` nor `Arc`-wrapped.
- No `Dfs`, scanner, context I/O handle, or object writer type became a production API parameter.
- The byte split helper is crate-private and memory-only; it derives ranges from already-known bounds and does not scan or publish.
- The ignored probe uses scanner access only inside tests, not as a production API seam.
- Metadata, Parquet facts, resolved table, reports, and existing split plans remain in-memory facts unless context methods perform I/O.
- Caller ergonomics for production publish are unchanged; no-prepass byte splits are not default and not yet a public publish spell.
- The result argues against direct adoption of the naive byte split: safe coverage was shown, but imbalance is too large to expect a clear `order_line` publish win without further split-point refinement.

## Obvious next delegated loop

Yes: promote this only one step further by deriving a no-prepass publish plan from the safe byte ranges, but first improve split-point selection for prefix/consecutive-byte bounds (especially shard 0 and shard 2) or run a bounded direct publish with the current imbalanced ranges solely as an experiment, not default.
