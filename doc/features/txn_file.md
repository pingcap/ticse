# File Based Transaction

**File Based Transaction** is a feature which pre-build all data of a transaction as one or more files (i.e. **txn file**). Then the **"txn files"** are written to **Cloud Storage Engine** as a whole (through **DFS**). This approach will greatly reduce overhead compared to writing row by row.

This document outlines the critical code path associated with the **File Based Transaction** feature.

## Write Flow

### Clients

On transaction committing, clients (e.g. TiDB) submit all data of the transaction to **tikv-worker**. Data is separated to files (called **txn chunk**) according to size. For each **txn chunk**, **tikv-worker** will return an unique **txn chunk id**. See [`chunkWriterClient.buildChunk`](https://github.com/tikv/client-go/blob/074830f9cb5b9735fd425ce45e8a90f69f917186/txnkv/transaction/txn_file.go#L887).

After all **txn chunks** are built, clients commit the transaction by 2PC. The **txn chunk ids** will be submit to **Cloud Storage Engine** in prewrite request. See [tidbcloud/pull/26](https://github.com/tidbcloud/kvproto/pull/26).

### `tikv-worker`

**tikv-worker** receives transaction data and builds **txn chunks**. See
[`cloud_worker::txn_chunk::create_txn_chunk`](../../components/cloud_worker/src/txn_chunk.rs).

#### Buffered chunk construction

The worker receives the whole request under memory admission, validates its
checksum, and then builds the txn chunk. After validating all entries, it
finalizes the chunk, uploads it to DFS, and returns the chunk id. Request storage
drops before finalization; the output retains its memory charge through upload.

### Cloud Storage Engine

#### Scheduler

* Prewrite
  
  On received prewrite request of transaction with **txn file**, **scheduler** will first **prepare** the txn chunks (pull data files from **DFS**, see [`Scheduler::build_and_scheduler_txn_file_cmd`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/src/storage/txn/scheduler.rs#L1758)). Then check conflict with existing latches and locks of other transactions (see [`GlobalLatches::acquire`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/src/storage/txn/region_latch.rs#L31) and [`TxnFileCommand::process_prewrite`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/src/storage/txn/commands/txn_file.rs#L313)). If no conflict is found, **schduler** constructs and propose the `TxnFileRef` (see **Data Structures** chapter below) carried by `CustomRequest` (see [`modifies_to_requests`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/cloud_server/src/raftkv.rs#L654)).

  New txn-file prewrites are also bounded by `storage.max-txn-file-locks-per-region`.
  The scheduler does a fast-path check on the applied region snapshot before chunk preparation, and
  `TxnFileCommand::process_prewrite` rechecks on the later execution snapshot to close concurrent
  admission races. Same-transaction updates for an already-visible txn-file lock remain allowed.

* Other Commands

  Process of other commands are similar to normal transactions. They all execute the procedures of transaction, then modify and propose the `TxnFileRef` if necessary. See `process_xxx` of [`TxnFileCommand`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/src/storage/txn/commands/txn_file.rs#L33).

  Non-prewrite txn-file commands keep the txn-file metadata observed when the command is built as an explicit optional snapshot. The snapshot may start as a live lock and later become finalized commit/rollback metadata in the same command. If the build snapshot and process snapshot disagree, the command returns a retryable region error before proposing any write: `EpochNotMatch` for shard-version changes, otherwise `StaleCommand`. If both snapshots miss the txn-file lock, existing missing-lock transaction behavior is preserved and no synthetic whole-region `TxnFileRef` is persisted.

  The scheduler still treats missing-lock txn-file commands as write commands through a scheduler-only latch marker. That marker serializes txn-file commands with one another but does not block normal per-key commands because it has no known key coverage and is never written to raft or kvengine metadata.

#### Preprocess

During preprocess, `ShardMeta` will trace alive transactions (neither committed nor rollback), which is used to block the region to be splited or merged as source. The reason of blocking is that the latch of **txn file** in **scheduler** is of region granularity (for scalability), so the region id must not be changed before transaction is committed or rollback.

Alive transactions are kept in [`ShardMeta::txn_file_locks`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/kvengine/src/meta.rs#L42), and persisted by property [`TXN_FILE_LOCKS`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/kvengine/src/shard.rs#L119).
For every live txn-file lock keyed by `start_ts`, `ShardMeta::txn_file_locks` must keep the latest applied `lock_val_prefix`. Heartbeat and `check_txn_status` updates therefore overwrite the previous prefix so split checks and active resolve reconstruct the current TTL and `min_commit_ts`.
Leader maintenance ticks proactively schedule active resolve for old-enough
txn-file locks from this metadata, using the preprocessed region start key only
for region routing. Split request paths themselves still reject immediately and
do not enqueue background resolve work. There is no per-region cooldown after a
finished attempt; retries are paced by `maintenance_tick_interval` plus the
existing worker/admission/concurrency limits.

After preprocessed, the `TxnFileRef` will be prepared (see [`Applier::handle_prepare_txn_file`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/rfstore/src/store/apply.rs#L1623)) and ready for applying.

See [`preprocess_txn_file_ref`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/rfstore/src/store/peer.rs#L2355) and [`ShardMeta::merge_txn_file_ref`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/kvengine/src/meta.rs#L1010).

#### Apply

During apply, for primary region, first write corresponding record to `EXTRA_CF` (see [`Applier::exec_txn_file_ref`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/rfstore/src/store/apply.rs#L503)). Then pass the `TxnFileRef` to **kvengine** through property of `TXN_FILE_REF` in write batch.

Process of applying in **kvengine**:

1. Merge `TxnFileRef` to currenty property of `TXN_FILE_REF`.
  
   Value of the property is a collection of `TxnFileRef` of transactions. The "Merge" action will overwrite `TxnFileRef` value of the same `start_ts`, or add to the collection if not existed. See [`Engine::merge_txn_file_ref`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/kvengine/src/write.rs#L313).
  
   The property of `TXN_FILE_REF` is mainly for persistence, which will be written to `ShardMeta` along with mem table flush. On recovery, **kvengine** will recover [`ShardData::lock_txn_files`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/kvengine/src/shard.rs#L965) from value of this property.

2. Merge `TxnFileRef` to `ShardData::lock_txn_files`.

   Value of `ShardData::lock_txn_files` is a collection of `TxnFile` of alive transactions. It's used to check conflict or return locks of the transactions.

   The `TxnFile` (see **Data Structures** below) is loaded by [`TxnChunkManager`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/kvengine/src/txn_chunk_manager.rs#L33) according to `TxnFileRef`.

   The "Merge" is similar with merge of property `TXN_FILE_REF`, overwrite value for the same `start_ts`, or add if not existed.

   See [`Engine::merge_lock_txn_files`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/kvengine/src/write.rs#L326).

3. Write to Mem Table

   If the transaction is committed, the `TxnFile` will be added to current writable mem table. As each mem table can have only one `TxnFile`, the writable mem table will be switched immediately.

   See [`Engine::write_txn_file_ref`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/kvengine/src/write.rs#L272).

4. Flush

   After switched, data of **txn file** will be flush to `L0` during flush process. Then the lifetime of the **txn file** is ended.

## Read Flow

Keys of alive transactions or all key-values of committed transactions can be retrieved by table iterator with `cf = LOCK_CF` or `cf = WRITE_CF`, respectively. See [`SnapAccess::new_table_iterator`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/kvengine/src/read.rs#L558).

Note that for alive transactions, table iterator only return keys of locks. Other fields of locks can be acquired by [`TxnFile::get_lock_val_prefix()`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/kvengine/src/table/txn_file.rs#L185). `ShardMeta::txn_file_locks` keeps the same latest lock prefix per `start_ts`, and [`TxnFileLocks::get_key_errors`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/kvengine/src/util.rs#L270) reconstructs `LockInfo` from that metadata.

## Data Structures

### TxnFileRef

[`TxnFileRef`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/kvenginepb/src/changeset.proto#L155) is the **reference** to **txn file**, which contains reference of data (i.e. id list of **txn chunks**) and meta data of the transaction.

### TxnFile

[`TxnFile`](https://github.com/tidbcloud/cloud-storage-engine/blob/32a1e0037a7da11604ec4dfeba5f434f58d902bb/components/kvengine/src/table/txn_file.rs#L130) is the memory object of a **txn file**, which contains meta data and all data of the transaction.

## Appendix: Buffered builder memory calibration

The opt-in
[calibration test](../../components/cloud_worker/src/txn_chunk/memory_bench.rs)
measures the current buffered receive/build/finalize flow. It uses the production
receiver, decoder, admission helpers and builder, with the checked insertion loop
mirrored from `create_txn_chunk`. Unlike the historical streaming comparison below,
it receives incrementally without preallocating the known fixture size.

Run without concurrent tests:

```sh
cargo test -p cloud_worker --features tikv/jemalloc --lib \
  measure_txn_chunk_builder_memory -- --ignored --nocapture --test-threads=1
```

The default is three repetitions per workload and encryption mode; override with
`TXN_MEMORY_BENCH_REPEATS`. Inputs include the historical workloads, 512-KiB values
around vector-growth boundaries, index-heavy entries with 0/16/64-byte values,
64-KiB values, and 1/8-MiB values. Input generation retains at most one encoded
entry plus the current fragment. Output length and CRC32 must match across
repetitions with the same encryption key; every run must release its reservation.

Heap peaks are baseline-subtracted jemalloc allocated-byte samples every 1 ms
and at phase boundaries, not RSS or exact allocation-event peaks. Receive, build,
and finalization are measured separately. HTTP transport and DFS are excluded.
The factor applies to the body length **including CRC32**, and is not the total
heap/input multiplier:

```text
build admission = body capacity + ceil(factor × body length)
finalization admission = ceil(factor × body length)
measured required factor =
    max(build peak - body capacity, finalization peak) / body length
```

The subtraction uses the charged `Vec` capacity, not allocator-rounded heap size,
so allocator rounding beyond that capacity consumes the factor allowance too.
Reception happens before builder admission and must be evaluated separately.
Tiny chunks and unmeasured allocation-event peaks remain outside a proportional
heuristic's guarantees; output capacity is reconciled after the builder drops.

### Default selection: 4.0

Measured on 2026-11-17 at revision `0f8c1553d5` plus the calibration test, on
Linux x86-64, Intel Xeon Gold 6240, `nightly-2026-01-30`, unoptimized test profile.
There were 25 input/fragment combinations, each tested encrypted and unencrypted,
three times: **150 successful runs**. The table takes the maximum of all six
runs per row, combining encryption modes and repetitions. Input MiB excludes
CRC32; the required-factor calculation includes it.

| Entries × nominal value size | Input MiB | Fragment KiB | Build peak MiB | Finalization peak MiB | Required factor |
| --- | --- | --- | --- | --- | --- |
| 100k × 256 B | 26.23 | 4 | 77.04 | 63.46 | 2.420× |
| 100k × 256 B | 26.23 | 64 | 77.06 | 63.48 | 2.421× |
| 64 × 512 KiB | 32.00 | 4 | 160.47 | 120.47 | 4.014× |
| 64 × 512 KiB | 32.00 | 64 | 160.47 | 120.47 | 4.014× |
| 488,065 × 256 B | 128.00 | 64 | 356.10 | 302.84 | 2.366× |
| 256 × 512 KiB | 128.00 | 64 | 400.46 | 320.49 | 2.504× |
| 1 × 512 KiB | 0.50 | 64 | 2.40 | 2.40 | 4.804× |
| 2 × 512 KiB | 1.00 | 64 | 5.49 | 4.24 | 4.488× |
| 3 × 512 KiB | 1.50 | 64 | 5.98 | 4.74 | 3.157× |
| 8 × 512 KiB | 4.00 | 64 | 20.49 | 15.49 | 4.121× |
| 31 × 512 KiB | 15.50 | 64 | 46.49 | 36.49 | 2.354× |
| 32 × 512 KiB | 16.00 | 64 | 80.48 | 60.49 | 4.030× |
| 33 × 512 KiB | 16.50 | 64 | 80.48 | 60.49 | 3.878× |
| 63 × 512 KiB | 31.50 | 64 | 92.48 | 72.49 | 2.301× |
| 65 × 512 KiB | 32.50 | 64 | 160.48 | 120.49 | 3.938× |
| 127 × 512 KiB | 63.50 | 64 | 184.48 | 144.49 | 2.275× |
| 129 × 512 KiB | 64.50 | 64 | 320.47 | 240.49 | 3.968× |
| 255 × 512 KiB | 127.50 | 64 | 368.47 | 288.50 | 2.263× |
| 257 × 512 KiB | 128.50 | 64 | 640.48 | 480.59 | 3.984× |
| 100k × 0 B | 1.81 | 64 | 7.31 | 8.83 | **4.872×** |
| 100k × 16 B | 3.34 | 64 | 11.61 | 11.57 | 3.468× |
| 100k × 64 B | 7.92 | 64 | 21.09 | 21.50 | 2.716× |
| 512 × 64 KiB | 32.01 | 64 | 160.03 | 120.07 | 3.999× |
| 32 × 1 MiB | 32.00 | 64 | 160.98 | 120.99 | 4.031× |
| 4 × 8 MiB | 32.00 | 64 | 167.99 | 127.99 | 4.250× |

Keep **4.0** as the utilization-oriented default, not a heap bound. All measured
inputs of 63.5 MiB or more fit within this allowance. Ratios above 4.0 occurred
on smaller inputs, where the absolute shortfall is generally modest:

| Workload | Required factor | Sampled heap above the 4.0 admission allowance |
| --- | --- | --- |
| 1 × 512 KiB | 4.804× | 0.40 MiB |
| 100k × 0 B | 4.872× | 1.58 MiB |
| 64 × 512 KiB | 4.014× | 0.46 MiB |
| 4 × 8 MiB | 4.250× | **7.98 MiB** |

The shortfall is `max(0, build peak - body capacity - 4 × body length,
finalization peak - 4 × body length)`. The 4 × 8-MiB workload is the largest
observed absolute shortfall and a notable exception to the small-overhead cases.
Overall, 4.0 underestimated sampled build/finalization heap in **54/150 runs**.
The matrix deliberately stresses allocation-growth boundaries; this count is
not a production exceedance rate. Even the historical 64 × 512-KiB workload
needs slightly more than 4.0 after subtracting the *charged* body capacity,
rather than its larger allocator-rounded allocation.

Use **6.0 as a conservative override** when additional reservation headroom is
more important than admission concurrency: it leaves 23.2% above the worst
observed factor, while 5.0 leaves 2.6%. Raising the factor from 4.0 to 6.0 changes
build admission from approximately **5× to 7×** body length when receive capacity
equals length, reducing memory-limited build concurrency by about **29%**.
Finalization retains 6× rather than 4×. These are reservation ratios, not measured
throughput changes. Choose an override using representative workload measurements;
neither value guarantees coverage of allocation-event peaks or an RSS bound.

Reception remains a separate limitation: exact incremental growth can overlap
old and new allocations and incur allocator rounding. The exact-128-MiB inputs
reached about **288 MiB** of sampled receive heap before builder admission.
Changing this factor does not cover that receive-phase transient, HTTP/DFS
allocations, or turn the shared limiter into an RSS ceiling.

## Appendix: Historical streaming benchmark results

All 12 cases were rerun on 2026-11-17 with exact receive-reservation changes
applied to revision `276be34f13`, on Linux x86-64 with an Intel Xeon Gold 6240
CPU, `nightly-2026-01-30`, and the unoptimized test profile. These replace the
previous measurements from different revisions. The historical opt-in
[benchmark](../../components/cloud_worker/src/txn_chunk/streaming_bench.rs)
compared receiving the complete body before building with the streaming receiver
at that revision. Each arrow means **buffered → streaming**. The current worker
uses buffered construction; these results do not measure its receive allocation
policy.

The buffered baseline reserves the known fixture body size, including CRC32,
once; streaming requests only the bytes needed for each arriving batch and
reuses existing capacity. Neither deliberately doubles receive capacity.
Allocator size-class rounding can still make allocated heap exceed requested
capacity. Production streaming does not preallocate from declared entry lengths.

Input is generated lazily, retaining at most one encoded entry plus the current
fragment. Receive/build timing includes generation and checksum validation.
Heap peaks are baseline-subtracted jemalloc allocated-byte samples at 1 ms
intervals, with samples at phase boundaries—not RSS or exact allocation-event
peaks. These single-run diagnostics exclude HTTP transport and DFS costs and are
not production performance guarantees.

Encoded input excludes the trailing CRC32. Multipliers divide each phase's peak
heap by the unrounded encoded input size. Final txn chunk size is the serialized
output length, including file metadata and encryption overhead where enabled,
not its allocation capacity; buffered and streaming output lengths and CRC32
fingerprints must match. Each run must release its memory reservation.

The 128 MiB workloads contain exactly 134,217,728 encoded bytes. Their final
values are shortened to 109 bytes (488,065-entry workload) and 519,424 bytes
(256-entry workload), respectively; all other values have the nominal size.

At the measured revision, run the benchmark without concurrent tests:

```sh
cargo test -p cloud_worker --features tikv/jemalloc --lib \
  measure_txn_chunk_streaming -- --ignored --nocapture --test-threads=1
```

| Entries × nominal value size | Encoded input MiB | Final txn chunk MiB | Fragment KiB | Encrypted | Receive/build peak MiB | Receive/build multiplier | Finalization peak MiB | Finalization multiplier | Receive/build MiB/s | Finalization ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100k × 256 B | 26.23 | 26.77 | 4 | no | 62.28 → 48.79 | 2.37× → 1.86× | 63.74 → 63.22 | 2.43× → 2.41× | 42.65 → 40.82 | 105.55 → 107.37 |
| 100k × 256 B | 26.23 | 26.77 | 4 | yes | 62.06 → 49.04 | 2.37× → 1.87× | 63.48 → 63.47 | 2.42× → 2.42× | 44.17 → 38.83 | 216.45 → 219.16 |
| 100k × 256 B | 26.23 | 26.77 | 64 | no | 62.10 → 49.17 | 2.37× → 1.87× | 63.52 → 63.47 | 2.42× → 2.42× | 44.53 → 42.58 | 105.96 → 106.36 |
| 100k × 256 B | 26.23 | 26.77 | 64 | yes | 62.11 → 49.17 | 2.37× → 1.87× | 63.53 → 63.47 | 2.42× → 2.42× | 44.81 → 39.89 | 220.11 → 226.43 |
| 64 × 512 KiB | 32.00 | 32.00 | 4 | no | 160.50 → 121.15 | 5.02× → 3.79× | 120.50 → 120.53 | 3.77× → 3.77× | 71.23 → 70.70 | 21.13 → 21.12 |
| 64 × 512 KiB | 32.00 | 32.00 | 4 | yes | 160.52 → 121.15 | 5.02× → 3.79× | 120.53 → 120.53 | 3.77× → 3.77× | 71.15 → 71.47 | 162.21 → 157.83 |
| 64 × 512 KiB | 32.00 | 32.00 | 64 | no | 160.52 → 121.21 | 5.02× → 3.79× | 120.52 → 120.53 | 3.77× → 3.77× | 70.53 → 74.84 | 21.99 → 20.77 |
| 64 × 512 KiB | 32.00 | 32.00 | 64 | yes | 160.53 → 121.21 | 5.02× → 3.79× | 120.53 → 120.53 | 3.77× → 3.77× | 72.52 → 72.92 | 157.71 → 157.59 |
| 488,065 × 256 B | 128.00 | 130.55 | 64 | no | 356.17 → 196.15 | 2.78× → 1.53× | 302.88 → 302.78 | 2.37× → 2.37× | 42.76 → 42.66 | 564.60 → 568.61 |
| 488,065 × 256 B | 128.00 | 130.55 | 64 | yes | 356.09 → 196.14 | 2.78× → 1.53× | 302.83 → 302.73 | 2.37× → 2.37× | 43.62 → 42.97 | 1079.75 → 1106.19 |
| 256 × 512 KiB | 128.00 | 128.01 | 64 | no | 400.47 → 241.80 | 3.13× → 1.89× | 320.51 → 320.52 | 2.50× → 2.50× | 75.47 → 79.76 | 85.10 → 86.26 |
| 256 × 512 KiB | 128.00 | 128.01 | 64 | yes | 400.50 → 241.81 | 3.13× → 1.89× | 320.52 → 320.53 | 2.50× → 2.50× | 75.66 → 79.68 | 641.60 → 629.58 |
