# OPUS: common-handle byte split refinement

## Intent

前篇 `Lexicographic Byte Split` 只循首个 differing byte 分段。其 safe，然于 `order_line` 见三空段，且尾 shard 不分：`9 ranges / 3 empty / max_to_avg 3.239`。今轮不令 publish 改道，惟小修 no-prepass split point 之择法：若 table row key bounds 显出 common handle 首个 integer datum，则不在 datum flag 前虚耗 split，而入其 ordered i64 payload 内取点。

此步之 business value：外部 playground 已可见 no-prepass range map 由“安全但偏斜”进为“安全且近均”。若后续欲试 publish，可少一层 setup scan，且不以空 range 浪费 worker。

## Shape of the change

旧法只知 shard range：

```rust
let split_ranges = byte_split_table_row_key_ranges(&shard_ranges, 4)?;
```

今令 helper 知 table row-key prefix，仍为 crate-private memory-only：

```rust
let table_range = TableRowKeyRange::new(ctx.keyspace_id(), table.table_info.id);
let shard_ranges = ctx.shard_scan_ranges(&table_range);
let split_ranges = byte_split_table_row_key_ranges(&table_range, &shard_ranges, 4)?;
```

其法有二层：

1. 先试 `Common-Handle Integer Byte Split`。
   - 若 shard 起点正是 table prefix，低界视作 ordered i64 zero。
   - 若 shard 上界是真实 common-handle integer row key，取其首个 `INT_FLAG + ordered i64` 作 high bound。
   - 若尾 shard 上界是 next table prefix，则借前一 exact span 估 high bound，仍只据 bounds，不扫 visible keys。
2. 若 row key 非此形，退回原 `lexicographic_byte_split_points`。

Range 仍 half-open，仍由 shard start 串至 shard end；helper 不 scan、不 publish、不写 DFS。

## Playground teaching story

令 real TPCC300 `order_line` 在四 core / 十六 GiB cap 下计数：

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
Playground byte_split_probe table=test.order_line ranges=12 target_ranges_per_shard=4 rows=90016327 min_range_rows=3296496 max_range_rows=8391084 empty_ranges=0 max_to_avg=1.119 elapsed_seconds=72.711

shard 0 rows: 7,803,271 / 8,097,102 / 8,099,691 / 8,391,084
shard 1 rows: 7,516,163 / 7,802,607 / 7,801,428 / 7,875,998
shard 2 rows: 7,729,509 / 7,799,282 / 7,803,696 / 3,296,496

test result: ok. 1 passed; finished in 73.17s
```

其义甚明：原 shard 0 之 `0,0,0,32,391,148` 已入 first integer payload 而化为四段；原 shard 2 之 `26,628,983` 借前一 exact span 得尾界，亦化为四段。总 row count 仍为 `90,016,327`，故无 overlap/gap 之兆。

## What changed

- `byte_split_table_row_key_ranges` 现受 `table_range`，以 table row-key prefix 辨 common-handle first integer payload。
- 新增 crate-private `Common-Handle Integer Byte Split` helpers：读首个 `INT_FLAG + ordered i64`，以 exact span 或前一 exact span 取 split points。
- 原纯 byte fallback 仍在，非 common-handle integer bounds 不被迫走新路。
- 既有 ignored real playground 继续 count ranges；对 `order_line` + 4 ranges/shard 追加断言：12 段、无空段、`max_to_avg <= 1.25`、总 rows 为 `90,016,327`。
- `TERMS.md` 增 `Common-Handle Integer Byte Split`。

## Hardened behavior

此轮未添常规 unit test。强化在既有 ignored real playground 内：它用真实 TPCC300 packed backup 计数，不以 synthetic fixture 自证 byte arithmetic。

Test-hardening judgment：保留此 ignored real assertion。它非 addition-only synthetic case；若 split 回退成旧法，`counts.len() == 12`、无空段、`max_to_avg <= 1.25` 皆会破。它非 happy-path single-point test，因为同一 probe 同时验证 shard-chain coverage、real scanner count、known row total、空段消失与 imbalance 上界。它非 tautological fixture test，因 row count 与 distribution 由真实 packed snapshot 读出，而非由生成器回显。

未加 synthetic byte-arithmetic unit：此等 test 多半喂自造 hex bounds，再证同一 bounds 出同一 split，价值薄，且易成 tautology。

## Validation

Real capped probe 如上，满足 `taskset -c 0-3` 与 `ulimit -v 16777216`。

Formatting and lint：

```text
make format
make clippy
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
```

`make clippy` completed；workspace 仍有既存 chrono/dead-code warnings outside `packed_to_iceberg`。Strict crate clippy completed without warnings from `packed_to_iceberg`.

## Boundary review

- `PackedExportContext` 仍是唯一 public real-I/O type。
- `PackedExportContext` 未 `Clone`，亦未包 `Arc`。
- 未把 `Dfs`、scanner、context I/O handle 暴露成 production API 参数。
- 新 helper crate-private，纯内存，惟读已知 table/shard bounds；不 scan visible keys，不 publish，不写 object store。
- Metadata、Parquet、resolved table、report types 仍只载 in-memory facts。
- Production publish default 未改；byte split publish 仍不存在，故无 caller 被暗中改路。
- Caller ergonomics 不增新 public ceremony；test/playground 侧只把 table range 明示传入 helper，使 split 依据之 domain prefix 清楚可见。

## Obvious next delegated loop

Yes：以此 improved no-prepass range map 作一个 playground-only / direct opt-in publish experiment，仍不得 default，量 `order_line` wall-clock 是否因省去 row-key prepass 而胜过当前 publish path。
