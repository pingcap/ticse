# OPUS: row-key split plan

## Intent

The former work made each shard walk only once, yet `order_line` still spent about one shard-wall per worker: roughly 935s to 1115s of scan/decode for each large shard. To divide that wall, a later publisher must know where one shard may be cut into independent row-key ranges.

This loop therefore adds the smallest visible step toward intra-shard parallelism: `PackedExportContext` can now derive a `Row-Key Split Plan` from real visible row keys in the packed snapshot.

The caller spell is narrow and keeps I/O behind the context:

```rust
let plan = ctx
    .plan_table_row_key_splits(&resolved_table, 5_000_000)
    .await?;
```

The plan is not yet an export scheduler. It is a safe map: each range is half-open `[start_key, end_key)`, carries a counted row total, and uses an end key made immediately after a real visible row key. Thus a later scanner may assign these ranges to workers without guessing byte ranges.

## Shape of the change

Old knowledge stopped at shard borders:

```text
order_line shard 0: one long scan/decode wall
order_line shard 1: one long scan/decode wall
order_line shard 2: one long scan/decode wall
```

New knowledge records actual intra-shard split ranges:

```text
shard 0: 5M + 5M + 5M + 5M + 5M + 5M + 2,391,148
shard 1: 5M + 5M + 5M + 5M + 5M + 5M +   996,196
shard 2: 5M + 5M + 5M + 5M + 5M + 1,628,983
```

The planner scans visible KVs only to count and mark row keys; it does not decode row values and it writes no Iceberg object. Under a Tokio runtime it uses at most three shard-scan workers, matching the four-core playground budget.

## Playground teaching story

First let a tiny in-process snapshot carry five `Analytics.Orders` rows and one neighbor-table row. Ask for two rows per split:

```text
cargo test -p packed_to_iceberg --features testexport \
  playground_plan_table_row_key_splits_from_snapshot -- --nocapture
```

The plan yields three ranges with row counts `[2, 2, 1]`. The test then rescans those planned key ranges through the table decoder and gets `[2, 2, 1]` again. The neighbor-table row is outside the table row-key range, so it cannot pad the counts. This is the small proof that the new boundary convention is not merely echoing fixture data: derived keys are fed back into the existing scanner/decode path.

Then let the real packed TPCC300 `order_line` table speak, under the required cap:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_plan_real_tpcc300_selected_table_row_key_splits \
  -- --ignored --nocapture --test-threads=1
```

Compact result:

```text
Playground split_plan table=test.order_line shards=3 ranges=20 rows=90016327 target_rows=5000000 max_range_rows=5000000 elapsed_seconds=72.347
```

Shard roll-up from the printed ranges:

| shard | planned ranges | rows |
| ---: | ---: | ---: |
| 0 | 7 | 32,391,148 |
| 1 | 7 | 30,996,196 |
| 2 | 6 | 26,628,983 |
| total | 20 | 90,016,327 |

A sample printed range, shortened only here for readability, shows that the public fact is the real key boundary, not a guessed ordinal:

```text
Playground split_range table=test.order_line shard=0 split=0 rows=5000000 start_key=780000027480...175f72 end_key=780000027480...000a00
```

The probe completes in about 72s because it counts keys without row decode or Parquet encode. This proves the next optimization surface: the current three shard walls can be refined into twenty counted ranges before changing publish scheduling.

## What changed

- Added `PackedExportContext::plan_table_row_key_splits(&ResolvedExportTable, target_rows_per_range)` as the only public I/O entry for deriving split points.
- Added in-memory split facts: `PackedExportTableSplitPlan` and `PackedExportRowKeyRange`.
- Added a bounded row-key split planner that scans actual visible snapshot keys and emits non-overlapping half-open ranges.
- Added an ignored real TPCC300 playground for selected-table split planning; it defaults to `order_line` and accepts `PACKED_TO_ICEBERG_PLAYGROUND_SPLIT_TARGET_ROWS`.
- Added `Row-Key Split Plan` to `TERMS.md`.

## Hardened behavior

One regular test was kept: `playground_plan_table_row_key_splits_from_snapshot`.

It is not a mere happy-path single-point test. The test asks the new planner for split keys, then re-enters the existing range scanner and decoder with those keys and checks the independent counts. It also keeps a neighbor table in the same snapshot, so an over-wide table range would be visible. The real TPCC300 probe remains ignored because it is an environment-bound playground, not a unit hardening path.

## Validation

Small split-plan proof:

```text
cargo test -p packed_to_iceberg --features testexport playground_plan_table_row_key_splits_from_snapshot -- --nocapture

test tests::playground_plan_table_row_key_splits_from_snapshot ... ok
```

Real TPCC300 probe under four cores and sixteen GiB virtual memory:

```text
test tests::Playground_plan_real_tpcc300_selected_table_row_key_splits ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 46 filtered out; finished in 72.79s
```

Formatting and linting:

```text
make format
make clippy
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
```

`make clippy` completed; the workspace still prints existing warnings outside this crate. The strict `packed_to_iceberg` clippy command completed with no warning from this crate. The function length guard over `components/packed_to_iceberg/src/*.rs` found no function above 100 lines.

## Boundary review

- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` remains neither `Clone` nor `Arc`-wrapped.
- No `Dfs`, `SnapshotKvScanner`, context, or object writer type became a production API parameter.
- The new plan/report types are in-memory facts only; they do not scan, publish, or hold object-store handles.
- Split planning writes no DFS object and does not change Iceberg metadata.
- Scanner sharing remains internal through the existing context-owned scanner handle.
- No new dependency was added.

## Next pressure

The obvious next delegated loop is to let the publish path consume this plan for `order_line`: replace the current shard-only scan tasks with planned row-key range tasks, while preserving the bounded scan queue and bounded data-file write queue. That should show whether one former shard decode wall can be divided across workers.
