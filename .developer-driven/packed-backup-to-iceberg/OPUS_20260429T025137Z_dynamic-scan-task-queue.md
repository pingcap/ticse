# OPUS: dynamic scan task queue for byte-split publish

## Intent

The previous `order_line` byte-split measurements showed that adding more byte ranges was not the next lever. With `8` ranges per shard, shard 2 ended around `929s`, shard 1 around `1075s`, and shard 0 around `1109s`; the last `35s` had only shard 0 active. The small scheduling question was therefore: are scan workers statically pinned to their preassigned range list?

They were. The task list was already interleaved by shard, but the worker partitioner handed every third task to the same worker. With three workers and an order like `shard0, shard1, shard2, shard0, ...`, each worker effectively stayed on one shard. A worker that finished the smaller shard had no later shard-0 or shard-1 work to steal.

This loop changes only that handoff. `InitialDataFileScanQueue` now keeps planned scan ranges in one bounded, shared `Dynamic Scan Task Queue`; each scan worker pops the next range after it finishes its current range. The existing one-item scan-to-write channel and bounded Parquet write queue still bound row-batch memory.

## Shape of the change

The scan pipeline remains:

```text
planned table ranges
  -> bounded scan workers
  -> one-slot scanned-batch channel
  -> bounded Parquet/DFS write queue
  -> progress observer and publish report
```

Only the handoff inside the scan-worker stage changed:

```text
before: worker 0 gets tasks 0,3,6,...; worker 1 gets 1,4,7,...
after:  worker asks the shared queue for one task, scans it, then asks again
```

The shard-round interleaver still matters. It makes the first three pops cover different shards. The dynamic queue then lets a worker that finishes a shorter shard range help whichever planned range is next.

No production API changed. Byte-split publish remains playground-only and opt-in. The internal scheduling improvement also applies to the same bounded scan queue used by normal packed publish, but it does not change table contents, metadata shape, observer callback facts, or the memory handoff limits.

## Playground teaching story

Let us repeat the current best no-prepass `order_line` publish shape, still under four CPU cores and the 16 GiB virtual-memory cap:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=4 \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

The plan still has no visible-key prepass:

```text
Playground byte_split_publish_plan table=test.order_line ranges=12 ranges_per_shard=4 setup_elapsed_seconds=0.000058
```

The first chunks show all three shards active immediately:

```text
Playground live_chunk table=test.order_line elapsed_seconds=23.749 part=0 shard=2 rows=500000 parquet_bytes=16338571 scan_decode_seconds=17.874 parquet_encode_seconds=5.833 dfs_write_seconds=0.040
Playground live_chunk table=test.order_line elapsed_seconds=25.041 part=1 shard=0 rows=500000 parquet_bytes=16273146 scan_decode_seconds=17.891 parquet_encode_seconds=7.110 dfs_write_seconds=0.039
Playground live_chunk table=test.order_line elapsed_seconds=25.293 part=2 shard=1 rows=500000 parquet_bytes=16339503 scan_decode_seconds=17.927 parquet_encode_seconds=7.325 dfs_write_seconds=0.039
```

Compact result:

```text
Playground table=test.order_line shards=3 parquet_files=186 rows=90016327 parquet_bytes=2940383306 max_file_rows=500000 max_file_bytes=16350754 elapsed_seconds=1076.184 timing_chunks=186 scan_decode_seconds_sum=3059.034 parquet_encode_seconds_sum=1034.375 dfs_write_seconds_sum=7.646 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/order_line/2/267abaf4-52aa-4560-ab7d-25d8499edfb0/test/order_line/metadata/00000-3ec2a78d-1d75-4f22-beb9-b92d109550e4.metadata.json
Playground byte_split_publish table=test.order_line split_ranges=12 ranges_per_shard=4 setup_elapsed_seconds=0.000058 publish_plus_setup_seconds=1076.184

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 47 filtered out; finished in 1076.67s
```

Tail view from the live progress stream:

```text
shard 0: chunks=67 rows=32391148 first_chunk_s=25.041 last_chunk_s=1076.128
shard 1: chunks=64 rows=30996196 first_chunk_s=25.293 last_chunk_s=1068.836
shard 2: chunks=55 rows=26628983 first_chunk_s=23.749 last_chunk_s=924.756
```

Compared with the prior `4` ranges/shard byte-split publish result of `1107.009s`, the same no-prepass mode is now `30.825s` faster. The final one-shard tail is about `7.3s` after shard 1 finishes, rather than the longer tail seen before. The remaining tail is now mostly the fact that shard 0 and shard 1 contain more rows than shard 2, not a worker being stuck idle with unclaimed scan tasks.

## Hardening decision

No regular unit test was added. The changed behavior is an internal scheduling policy for an existing bounded queue. A synthetic test that pushes made-up tasks through the private queue would mostly prove the same fixture order that the test constructed, and would not validate the real tail source.

The ignored real playground is the right hardening seam for this loop: it exercises real `PackedExportContext` publish, the actual snapshot scanner, real MinIO object reads and writes, Parquet encoding, Iceberg metadata/manifest readback, progress observer callbacks, and the complete `90,016,327`-row `order_line` result.

## Validation

Real capped validation used the command shown above. It published `test.order_line` from the real TPCC300 packed backup at `juncen-native-br/backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta`, wrote `186` Parquet data files plus Iceberg metadata/manifest objects, read the published table facts back, and counted all `90,016,327` rows.

Formatting and lint:

```text
make format
make clippy
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
```

`make clippy` completed with existing workspace warnings outside this crate. The strict `packed_to_iceberg` clippy command completed without warnings from this crate.

## Boundary review

- Byte-split publish is still not default.
- No public production API was added or changed.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- The scan queue shares only planned range tasks; it does not expose `Dfs`, scanner, context I/O handles, or object writers as production API parameters.
- Metadata, Parquet, resolved table, report, and split-plan values remain in-memory facts.
- Existing progress observer semantics remain completion-order observational callbacks.
- The scan-to-write channel remains size `1`, and the data-file write queue remains bounded.
- No new dependency was added.
- The touched functions stay below the 100-line limit.

## Obvious next delegated loop

Yes. The next smallest useful loop is to use this dynamic queue result as the new baseline and either run the all-table TPCC300 byte-split budget measurement with `4` ranges/shard, or stay on `order_line` and inspect the remaining two-shard tail now that worker-level task stealing is no longer the obvious bottleneck.
