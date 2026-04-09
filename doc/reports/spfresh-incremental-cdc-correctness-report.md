# SPFresh Incremental CDC Correctness Report

Date: 2026-04-11

Branch under test: `support-vector-v2`

Validated context honored in this report:

- Main repo branch: `support-vector-v2`
- Main repo includes the Step 11 correctness and stability fixes that were validated over the course of this workflow:
  - `5174659ba cloud_server: register cdc observer before node start`
  - `d23c78160 cloud_worker: advance spfresh applied ts on idle catch-up`
  - `34ae626cd cloud_worker: relax spfresh lag budget rebuild`
  - `ad8ce89ec cloud_worker: retry spfresh apply write conflicts`
  - `ed42275d9 cloud_worker: rescan empty spfresh cdc regions`
- Prevalidated live CDC artifact paths:
  - `/tmp/step11_eventfeed_req.json`
  - `/tmp/step11_eventfeed_live.out`
- Local validation environment:
  - TiDB: `127.0.0.1:4123`
  - worker debug: `http://127.0.0.1:19000`

## Summary

On 2026-04-11, the targeted `cloud_worker` unit tests passed, the prevalidated live CDC artifact still showed row events continuing after `INITIALIZED`, and a fresh local 60K dataset validated post-bootstrap incremental continuation with insert, update, and delete waves on `test.sample`.

This report remains the 60K correctness artifact for Step 11. The later 1M stability fixes listed above are part of the final main-branch context, and their end-to-end runtime outcome is covered by `doc/reports/spfresh-incremental-cdc-perf-report.md`.

Two harness caveats were observed and are part of the evidence:

1. The stock `~/projects/tidb-vector-bench/main.py local load` path created `test.sample` without an inline vector index, so the worker lifecycle endpoint stayed empty.
2. After manually recreating `test.sample` with an inline SPFresh index, the stock 2000-row load batches pushed the runtime into `runtime_state="failed"` with `last_error="incremental runtime requires rebuild: commit_ts_batch_too_large"`.

To complete the required Step 11 correctness validation without modifying any product repo, I used throwaway helper scripts under `/tmp` to recreate the same 60K dataset with capped transaction size and coarse async backpressure. That restored a healthy lifecycle row and allowed live insert/update/delete continuation checks with barrier-based catch-up confirmation.

## Environment Verification

Command:

```bash
git branch --show-current
mysql -h 127.0.0.1 -P 4123 -u root -N -e 'select 1'
curl -sS http://127.0.0.1:19000/debug/spfresh/incremental_lifecycle | head -c 800
```

Key output:

```text
support-vector-v2
1
[]
```

This confirms the current main-branch context, live TiDB connectivity, and an initially reachable but empty lifecycle endpoint.

## Targeted Test Evidence

### 1. `cloud_worker` incremental correctness tests

Command:

```bash
cargo test -p cloud_worker test_out_of_order_updates_apply_in_commit_ts_order -- --test-threads 1
```

Key output:

```text
running 1 test
test spfresh_incremental::tests::test_out_of_order_updates_apply_in_commit_ts_order ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 117 filtered out; finished in 0.00s
```

Command:

```bash
cargo test -p cloud_worker test_applied_base_ts_does_not_advance_when_txn_rolls_back -- --test-threads 1
```

Key output:

```text
running 1 test
test spfresh_incremental::tests::test_applied_base_ts_does_not_advance_when_txn_rolls_back ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 117 filtered out; finished in 0.00s
```

Command:

```bash
cargo test -p cloud_worker test_missing_old_value_transitions_to_needs_rebuild -- --test-threads 1
```

Key output:

```text
running 1 test
test spfresh_incremental::tests::test_missing_old_value_transitions_to_needs_rebuild ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 117 filtered out; finished in 0.00s
```

Command:

```bash
cargo test -p cloud_worker test_duplicate_events_at_or_before_applied_base_ts_are_ignored -- --test-threads 1
```

Key output:

```text
running 1 test
test spfresh_incremental::tests::test_duplicate_events_at_or_before_applied_base_ts_are_ignored ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 117 filtered out; finished in 0.00s
```

Interpretation:

- Out-of-order updates are applied in commit-ts order.
- Rollback does not advance `applied_base_ts`.
- Missing `old_value` transitions to rebuild.
- Duplicate events at or before `applied_base_ts` are ignored.

### 2. Observer-registration test command

Command:

```bash
cargo test -p raftstore test_new_observer_registration_does_not_affect_existing_host_clones -- --test-threads 1
```

Key output:

```text
running 0 tests
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 38 filtered out; finished in 0.00s
```

Interpretation:

- The exact command provided for this report branch completed successfully but did not execute a matching test body.
- I am not counting this command as direct runtime evidence for observer clone behavior.
- The already-validated repo context still matters here: the main repo contains `5174659ba cloud_server: register cdc observer before node start`.

### 3. Additional source-level regression tests worth citing

- `components/cloud_worker/src/vector_load.rs:3841` defines `test_finalize_after_barrier_writes_ready_state_and_applied_base_ts`.
- `components/cloud_worker/src/vector_search.rs:1708` defines `test_select_search_snapshot_plan_uses_applied_base_ts_for_table_lookup`.

These source locations support the live evidence below: finalize persists ready state plus `applied_base_ts`, and search planning uses `AppliedBaseTs` for table lookup.

## Prevalidated Live CDC Artifact

Artifact reused as allowed:

```text
/tmp/step11_eventfeed_live.out
```

Short excerpt around bootstrap completion:

```text
"commitTs": "465536270632222724",
"type": "COMMITTED",
"opType": "PUT",
...
"type": "INITIALIZED"
```

Short excerpt from the later live event block:

```text
"startTs": "465536307935313924",
"commitTs": "465536307935313925",
"type": "COMMITTED",
"opType": "PUT"
```

Interpretation:

- The prevalidated artifact still shows the feed reaching `INITIALIZED`.
- A later live `COMMITTED` `PUT` arrived after that point, which is consistent with the already-verified direct live repro for the observer-registration fix.

## 60K Dataset Validation (`~/projects/tidb-vector-bench`)

### 1. Stock harness behavior without inline index

Commands:

```bash
cd ~/projects/tidb-vector-bench
source env/bin/activate
python3 main.py local clean
python3 main.py local load
mysql -h 127.0.0.1 -P 4123 -u root -N -e "SHOW CREATE TABLE test.sample\G"
curl -sS http://127.0.0.1:19000/debug/spfresh/incremental_lifecycle
```

Key outputs:

```text
+ Dropping tables...
+ Done
...
  - Insert PK: 58000
+ Done
```

```text
CREATE TABLE `sample` (
  `id` int unsigned NOT NULL,
  `vec` vector(784) NOT NULL
)
```

```json
[]
```

Interpretation:

- The stock `tidb-vector-bench` load path inserts the required 60K rows.
- On 2026-04-11 it did not create an inline SPFresh index, so this stock path alone could not satisfy the lifecycle-based Step 11 checks.

### 2. Manual inline-index recreation plus stock 60K load failure

Commands:

```bash
mysql -h 127.0.0.1 -P 4123 -u root -N -e "
DROP TABLE IF EXISTS test.sample;
CREATE TABLE test.sample (
  id INT UNSIGNED NOT NULL,
  vec VECTOR(784) NOT NULL,
  VECTOR INDEX idx_vec_spfresh_l2 ((vec_l2_distance(vec))) USING SPFRESH
);
SHOW CREATE TABLE test.sample\G"
```

```bash
cd ~/projects/tidb-vector-bench
source env/bin/activate
python3 main.py local load
curl -sS http://127.0.0.1:19000/debug/spfresh/incremental_lifecycle
```

Key outputs:

```text
CREATE TABLE `sample` (
  `id` int unsigned NOT NULL,
  `vec` vector(784) NOT NULL,
  VECTOR INDEX `idx_vec_spfresh_l2`((VEC_L2_DISTANCE(`vec`)))
)
```

```json
[{"keyspace_id":1,"table_id":162,"index_id":1,"runtime_state":"failed",...,"buffered_events":1024,...,"last_error":"incremental runtime requires rebuild: commit_ts_batch_too_large",...}]
```

Interpretation:

- Recreating the table with the same inline SPFresh DDL shape used by VectorDBBench immediately exposed a real loader limitation in the stock 2000-row 60K harness.
- This failure is consistent with the Step 10 harness fixes already called out in the validated context: transaction size must be capped and the load path must apply coarse async catch-up backpressure.

### 3. Backpressured 60K load using the same dataset and local playground

Helper scripts created under `/tmp` only:

- `/tmp/step11_spfresh_60k_loader.py`
- `/tmp/step11_spfresh_barrier.py`
- `/tmp/step11_spfresh_lifecycle_row.py`

Load command:

```bash
cd ~/projects/tidb-vector-bench
source env/bin/activate
python3 /tmp/step11_spfresh_60k_loader.py
```

Key output milestones:

```json
{"index_id": 1, "inserted": 4096, "table_id": 168}
{"index_id": 1, "inserted": 32768, "table_id": 168}
{"index_id": 1, "inserted": 60000, "table_id": 168}
```

Barrier command after load:

```bash
cd ~/projects/tidb-vector-bench
source env/bin/activate
python3 /tmp/step11_spfresh_barrier.py 120 0.5
```

Key output:

```json
{"applied_base_ts": 465537774275264597, "barrier_ts": 465537775559770139, "buffered_events": 0, "global_resolved_ts": 465537775782854658, "index_id": 1, "lag_seconds": 7, "last_error": null, "runtime_state": "running", "status": "caught_up", "table_id": 168}
```

Metadata and lifecycle identification commands:

```bash
mysql -h 127.0.0.1 -P 4123 -u root -N -e "
SELECT TABLE_NAME,TIDB_TABLE_ID FROM information_schema.tables
WHERE table_schema='test' AND table_name='sample';
SELECT TABLE_NAME,KEY_NAME,INDEX_ID,EXPRESSION FROM information_schema.tidb_indexes
WHERE table_schema='test' AND table_name='sample';"

curl -sS http://127.0.0.1:19000/debug/spfresh/incremental_lifecycle
```

Key outputs:

```text
sample	168
sample	idx_vec_spfresh_l2	1	NULL
```

```json
{"table_id":168,"index_id":1,"runtime_state":"running","applied_base_ts":465537774275264597,"global_resolved_ts":465537778142150659,"lag_seconds":16,"buffered_events":0,"last_error":null}
```

Interpretation:

- The active `test.sample` table is `table_id=168`, with `idx_vec_spfresh_l2` as `index_id=1`.
- The matching lifecycle row stayed in `runtime_state="running"` and reached the barrier success condition required by the updated harness semantics:
  - `global_resolved_ts >= barrier_ts`
  - `buffered_events == 0`

### 4. Search on the fully built 60K table

Command:

```bash
cd ~/projects/tidb-vector-bench
source env/bin/activate
python3 main.py local test
```

Key output:

```text
Recall@100: 100.00%
| └─SPFreshVectorScan_19 | 100 | 100 | root | table:sample, index:idx_vec_spfresh_l2(vec) | ... vector_search: {partitions_scanned: 520, vectors_scanned: 46718, table_lookup_keys: 139, table_lookup_bytes: 438404, search: 15ms, table_lookup: 6ms, tikv_client_rpc_count: 2, tikv_client_rpc: 7.17ms} | ...
```

Interpretation:

- The query plan used `SPFreshVectorScan`.
- The baseline 60K query returned `Recall@100: 100.00%`.
- `vectors_scanned` and table-lookup metrics were stable before any post-bootstrap incremental waves.

## Incremental Continuation After Bootstrap

The following manual SQL waves were applied to the healthy 60K table after the bootstrap barrier completed.

### 1. Insert wave

SQL command:

```bash
mysql -h 127.0.0.1 -P 4123 -u root -N -e "
INSERT INTO test.sample SELECT 60000, vec FROM test.sample WHERE id = 0;
SELECT ROW_COUNT() AS rows_inserted;
SELECT COUNT(*) AS inserted_row_exists FROM test.sample WHERE id = 60000;"
```

Key output:

```text
1
1
```

Immediate lifecycle snapshot:

```bash
cd ~/projects/tidb-vector-bench
source env/bin/activate
python3 /tmp/step11_spfresh_lifecycle_row.py
```

Key output:

```json
{"table_id":168,"index_id":1,"row":{"runtime_state":"running","applied_base_ts":465537792599130113,"global_resolved_ts":465537792848166913,"lag_seconds":2,"buffered_events":0,"last_error":null}}
```

Barrier confirmation:

```bash
cd ~/projects/tidb-vector-bench
source env/bin/activate
python3 /tmp/step11_spfresh_barrier.py 120 0.5
```

Key output:

```json
{"applied_base_ts": 465537792599130113, "barrier_ts": 465537795076653064, "buffered_events": 0, "global_resolved_ts": 465537795207462913, "index_id": 1, "lag_seconds": 11, "last_error": null, "runtime_state": "running", "status": "caught_up", "table_id": 168}
```

Post-wave search:

```bash
cd ~/projects/tidb-vector-bench
source env/bin/activate
python3 main.py local test
```

Key output:

```text
Recall@100: 100.00%
| └─SPFreshVectorScan_19 | ... vectors_scanned: 46718 ... search: 17ms, table_lookup: 6ms ...
```

### 2. Update wave

SQL command:

```bash
mysql -h 127.0.0.1 -P 4123 -u root -N -e "
UPDATE test.sample
SET vec = (SELECT vec FROM (SELECT vec FROM test.sample WHERE id = 3) AS src)
WHERE id = 1;
SELECT ROW_COUNT() AS rows_updated;"
```

Key output:

```text
1
```

Immediate lifecycle snapshot:

```json
{"table_id":168,"index_id":1,"row":{"runtime_state":"running","applied_base_ts":465537800306163713,"global_resolved_ts":465537800712486915,"lag_seconds":3,"buffered_events":0,"last_error":null}}
```

Barrier confirmation:

```json
{"applied_base_ts": 465537800306163713, "barrier_ts": 465537803097997320, "buffered_events": 0, "global_resolved_ts": 465537803334189059, "index_id": 1, "lag_seconds": 13, "last_error": null, "runtime_state": "running", "status": "caught_up", "table_id": 168}
```

Post-wave search:

```text
Recall@100: 100.00%
| └─SPFreshVectorScan_19 | ... vectors_scanned: 46718 ... search: 14ms, table_lookup: 6ms ...
```

### 3. Delete wave

SQL command:

```bash
mysql -h 127.0.0.1 -P 4123 -u root -N -e "
DELETE FROM test.sample WHERE id = 2;
SELECT ROW_COUNT() AS rows_deleted;
SELECT COUNT(*) AS deleted_row_exists FROM test.sample WHERE id = 2;"
```

Key output:

```text
1
0
```

Immediate lifecycle snapshot:

```json
{"table_id":168,"index_id":1,"row":{"runtime_state":"running","applied_base_ts":465537808183853057,"global_resolved_ts":465537809127309325,"lag_seconds":5,"buffered_events":0,"last_error":null}}
```

Barrier confirmation:

```json
{"applied_base_ts": 465537808183853057, "barrier_ts": 465537811172032520, "buffered_events": 0, "global_resolved_ts": 465537811224461315, "index_id": 1, "lag_seconds": 13, "last_error": null, "runtime_state": "running", "status": "caught_up", "table_id": 168}
```

Post-wave search:

```text
Recall@100: 100.00%
| └─SPFreshVectorScan_19 | ... vectors_scanned: 46718 ... search: 17ms, table_lookup: 6ms ...
```

Final row-count check:

```bash
mysql -h 127.0.0.1 -P 4123 -u root -N -e "
SELECT COUNT(*) AS total_rows, SUM(id=60000) AS inserted_id_present, SUM(id=2) AS deleted_id_present
FROM test.sample;"
```

Key output:

```text
60000	1	0
```

Interpretation:

- The insert, update, and delete waves were all visible after their barrier.
- `applied_base_ts` advanced monotonically across the three waves.
- `runtime_state` remained `running`.
- `buffered_events` returned to `0` after each wave.
- Search continued to use `SPFreshVectorScan` with unchanged recall and unchanged `vectors_scanned` on this 60K workload.

## Lagged but Self-Consistent Read Evidence

### 1. Lifecycle fields

Barrier success after the 60K load:

```json
{"applied_base_ts": 465537774275264597, "barrier_ts": 465537775559770139, "global_resolved_ts": 465537775782854658, "buffered_events": 0, "lag_seconds": 7}
```

Wave snapshots:

- Insert wave snapshot: `applied_base_ts=465537792599130113`, `global_resolved_ts=465537792848166913`, `buffered_events=0`, `lag_seconds=2`
- Update wave snapshot: `applied_base_ts=465537800306163713`, `global_resolved_ts=465537800712486915`, `buffered_events=0`, `lag_seconds=3`
- Delete wave snapshot: `applied_base_ts=465537808183853057`, `global_resolved_ts=465537809127309325`, `buffered_events=0`, `lag_seconds=5`

Interpretation:

- The worker can lag in wall-clock terms (`lag_seconds` non-zero) while still producing self-consistent reads.
- Each barrier proves consistency at a concrete target point by reaching `global_resolved_ts >= barrier_ts` with `buffered_events == 0`.

### 2. Search metrics endpoint

Requested narrow metrics command:

```bash
curl -sS http://127.0.0.1:19000/metrics | rg -n "tikv_worker_spfresh_(rerank_rows_missing_total|rerank_vector_missing_total|search_vectors_scanned)"
```

Key output:

```text
tikv_worker_spfresh_search_vectors_scanned_sum 373744
tikv_worker_spfresh_search_vectors_scanned_count 8
```

Average scanned vectors from the metrics endpoint:

```text
373744 / 8 = 46718
```

This matches the repeated `EXPLAIN ANALYZE` output for the 60K search plan.

The same endpoint did not emit `tikv_worker_spfresh_rerank_rows_missing_total` or `tikv_worker_spfresh_rerank_vector_missing_total` on this environment at the time of the report. The exact grep command returned no matching lines for those two names.

### 3. Applied-base-ts table lookup semantics

`components/cloud_worker/src/vector_search.rs:1708` defines `test_select_search_snapshot_plan_uses_applied_base_ts_for_table_lookup`.

This source-level regression test aligns with the live 60K search evidence:

- the search plan used `SPFreshVectorScan`
- the table lookup portion stayed stable across post-bootstrap waves
- barrier snapshots showed monotonic `applied_base_ts` advancement

Together, that is consistent with the intended "lagged but self-consistent" snapshot semantics.

## Conclusion

Conclusion as of 2026-04-11:

- The incremental runtime behavior itself is correct on the validated branch once the load path respects the Step 10 harness semantics:
  - inline SPFresh index at table creation
  - capped insert transaction size
  - coarse async catch-up backpressure
  - barrier success defined as `global_resolved_ts >= barrier_ts && buffered_events == 0`
- Post-bootstrap incremental continuation worked for insert, update, and delete waves on the 60K local dataset.
- Search remained stable and used `SPFreshVectorScan`, with `Recall@100: 100.00%` and repeated `vectors_scanned=46718` on the 60K checks.

Launch caveat:

- The stock `tidb-vector-bench` 60K harness is not directly usable as-is for Step 11 because:
  - its stock `main.py local load` path created `test.sample` without an inline vector index on 2026-04-11
  - once an inline SPFresh index was added, its 2000-row transactions triggered `commit_ts_batch_too_large`

Minimal next step:

- Keep product code unchanged.
- Update the non-product 60K harness to mirror the already-fixed VectorDBBench semantics: inline vector index creation, capped insert batches, and coarse async backpressure.
