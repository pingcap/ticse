# OPUS: stock uses the ten-core playground with 5x5 publish workers

## Intent

The previous all-table proof stopped at `test.stock`: the table already had 56 byte-split ranges, but the streamed publish path still used three scan workers and three Parquet/write workers from the earlier four-core playground shape.

This loop adds one narrow, test-only playground control: a caller running the ignored real TPCC playground can opt into bounded publish worker counts for the ten-core budget. Production defaults stay unchanged. The business value is immediate diagnosis and improvement for the current blocker table without changing the library API that normal callers rely on.

## Playground teaching story

Let us keep byte-split publish explicit, then tell the selected-table playground to use five scan/decode workers and five Parquet encode/write workers. Each stage remains capped at ten workers, matching the ten-core budget rather than creating an unbounded queue:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=stock \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=5 \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=5 \
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

The playground now prints the chosen worker limits before publishing the table:

```text
Playground publish_concurrency table=test.stock scan_workers=5 write_workers=5 max_workers_per_stage=10
Playground byte_split_publish_plan table=test.stock ranges=56 ranges_per_shard=8 setup_elapsed_seconds=0.000113
```

The selected `stock` export completed under the same ten-core and 16 GiB caps:

```text
Playground table=test.stock shards=7 parquet_files=74 rows=30000000 parquet_bytes=9182249527 max_file_rows=500000 max_file_bytes=152801099 elapsed_seconds=335.167 timing_chunks=74 scan_decode_seconds_sum=1346.908 parquet_encode_seconds_sum=1099.698 dfs_write_seconds_sum=21.486 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/stock/2/2d96e30e-d3e9-44bf-b17f-494d6ab87476/test/stock/metadata/00000-426b07a6-6cc3-4de4-9864-cf40fc0ddc6b.metadata.json
Playground byte_split_publish table=test.stock split_ranges=56 ranges_per_shard=8 setup_elapsed_seconds=0.000113 publish_plus_setup_seconds=335.167
Playground publish_concurrency_result table=test.stock scan_workers=5 write_workers=5

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 47 filtered out; finished in 335.68s
```

The scan/decode and encode sums are still near the earlier `stock` observation (`1341.261s` scan/decode and `1110.956s` encode). The wall time fell from the previous all-table `stock` measurement of `503.837s` to `335.167s` because the same CPU work overlapped across more bounded workers. In stage-time terms, the run used about `7.36` worker-seconds per wall second for scan/decode + encode + DFS write, instead of about `4.91` in the earlier three-by-three shape.

That result means `stock` was not saturated by byte-split ranges alone. The next end-to-end question is whether the all-table playground can now fit the 900 second budget with the same explicit 5x5 publish worker setting.

## Interface

Two test-only environment variables are now recognized by the TPCC playground helpers:

```text
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=5
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=5
```

They set `PackedExportContext`'s internal streamed-publish worker limits only inside crate tests. The default remains three scan workers and three encode/write workers. Each supplied value must be positive and no larger than ten.

The write side is named for the existing bounded data-file queue: each worker encodes one row chunk to Parquet and writes the resulting object through DFS. The public `PackedExportContext` API does not gain a production concurrency parameter.

## Validation

- `make format`
- `make clippy` completed for the workspace. The output still contains repository-wide deprecation warnings in existing crates outside this loop; the `packed_to_iceberg` changes did not add a new warning.
- The real selected-table `stock` playground command above completed under `taskset -c 0-9` and `ulimit -v 16777216` with `elapsed_seconds=335.167`.

## Hardening decision

No regular test was added. The behavior is a test-only performance playground knob whose value is the real MinIO packed backup measurement. A synthetic unit test for setting `5` and reading `5` back would be a weak fixture test; a regular timing assertion would be machine-dependent. The ignored real playground remains the right hardening seam for this loop.

## Boundary review

- Byte-split publish remains playground-only and opt-in.
- Publish concurrency overrides are playground-only, bounded, and non-default.
- Production publish defaults remain three scan workers and three encode/write workers.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a normal production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- No dependency was added.
- The touched functions remain under the 100-line limit after extracting the playground concurrency helper.

## Obvious next delegated loop

Yes. Run the all-business-table TPCC300 playground under the same ten-core and 16 GiB caps with byte-split publish set to eight ranges per shard and publish concurrency set to 5x5. That is the smallest proof that this `stock` improvement actually moves the end-to-end 15 minute target.
