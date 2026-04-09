# SPFresh Incremental CDC Performance Report

Date: 2026-04-11

Branch under test: `support-vector-v2`

Validated context honored in this report:

- Main repo branch: `support-vector-v2`
- Main repo includes the Step 11 stability fixes that were required to finish the 1M path:
  - `5174659ba cloud_server: register cdc observer before node start`
  - `d23c78160 cloud_worker: advance spfresh applied ts on idle catch-up`
  - `34ae626cd cloud_worker: relax spfresh lag budget rebuild`
  - `ad8ce89ec cloud_worker: retry spfresh apply write conflicts`
  - `ed42275d9 cloud_worker: rescan empty spfresh cdc regions`
- `~/projects/VectorDBBench` is on branch `support-spfresh` and already includes the Step 10 harness fixes:
  - `1a9a118 tidb: inline spfresh index creation in bench`
  - `06b226f tidb: cap spfresh insert transaction size`
  - `7408b51 tidb: backpressure spfresh incremental loads`
  - `1ea401a tidb: wait for spfresh resolved catch-up`

## Scope

This report records the reproducible Step 11 benchmark evidence required by `workflow.md`:

- fresh `load-search-1m-local`
- two warmed `search-1m-local` reruns on the same loaded table
- `vectors_scanned` regression check
- one attempt of the existing `load-search-10m-remote` target

Two interpretation notes are important:

1. After Step 10, the table is created with the SPFresh vector index inline, so there is no post-load `ALTER TABLE ADD VECTOR INDEX` phase anymore.
2. `optimize_duration` now measures only the final async catch-up barrier wait. It is not directly comparable to the old "full build time" number from the pre-incremental harness.

## Reproduction Commands

Start the local TiDB CSE playground used for the successful 1M run:

```bash
/DATA/disk1/qiuyang/projects/tiup/bin/tiup-playground nightly \
  --mode=tidb-cse \
  --db.binpath=/DATA/disk1/qiuyang/projects/tidb-cse/bin/tidb-server \
  --kv.binpath=/DATA/disk1/qiuyang/projects/cloud-storage-engine/target/release/tikv-server \
  --pd.binpath=/DATA/disk1/qiuyang/projects/pd-cse/bin/pd-server \
  --kv.config /tmp/tikv-step11e2e-cdc.toml \
  --tiflash.compute 0 \
  --tiflash.write 0 \
  --cse.s3_endpoint http://10.2.12.79:9000 \
  --db.port 4123 \
  --tag qy-vector-v2-step11e2e-r4
```

Fresh 1M load + search:

```bash
cd ~/projects/VectorDBBench
source .venv/bin/activate
WORKER_DEBUG_URL=http://127.0.0.1:19000 make load-search-1m-local
```

Warmed 1M search reruns:

```bash
cd ~/projects/VectorDBBench
source .venv/bin/activate
WORKER_DEBUG_URL=http://127.0.0.1:19000 make search-1m-local
```

`vectors_scanned` regression check:

```bash
cd ~/projects/VectorDBBench
source .venv/bin/activate
mysql --comments --host 127.0.0.1 --port 4123 -u root -e "source query.sql;"
```

Existing 10M remote target:

```bash
cd ~/projects/VectorDBBench
source .venv/bin/activate
WORKER_DEBUG_URL=http://127.0.0.1:19000 make load-search-10m-remote
```

Post-run lifecycle health check:

```bash
curl -s http://127.0.0.1:19000/debug/spfresh/incremental_lifecycle
```

## Baseline for Comparison

Per `.agents/skills/spfresh-vector-index-perf/SKILL.md`, the reference 1M baseline on the same machine class was:

| Metric | Baseline |
| --- | --- |
| pre-Step-10 build time | `optimize_duration ~= 453s` |
| warmed search QPS | `~930` |
| recall | `~0.9511` |
| `vectors_scanned` | `~60k` |

That baseline still matters for QPS, recall, and scan-volume regression checks. The build-time line is no longer apples-to-apples because the benchmark no longer performs a separate post-load index build.

## Fresh 1M Result

Log: `/tmp/step11_after_empty_rescan_fix_load_search_1m_local.log`

Key evidence:

```text
2026-04-11 22:16:12,477 TiDB/SPFresh async incremental catch-up reached barrier_ts=465545977780240393 applied_base_ts=465545977780240386 global_resolved_ts=465545977819561986 buffered_events=0 lag_seconds=2 runtime_state=running
2026-04-11 22:53:16,527 TiDB | 2026-04-11T22:11:55.736766 Search Performance Test (1M Dataset, 768 Dim) tidb-spfresh | 2158.2342 606.9539 0.0413 0.0388 0.6862 0 | :)
```

Observed metrics:

| Run | load_duration | optimize_duration | QPS | p99 | p95 | recall | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| fresh 1M | `2158.2342s` | `3.0153s` | `606.9539` | `0.0413s` | `0.0388s` | `0.6862` | `:)` |

Interpretation:

- The new harness semantics are active: the table was loaded with the index already present, and the final `optimize()` stage waited for the async incremental path to catch up to a barrier TS.
- The run completed successfully end to end on the main branch after the Step 11 stability fixes.
- The barrier wait itself is small (`3.0153s`), which is consistent with "load first, then wait for the remaining async tail" rather than "build a brand-new index after load".

## Warmed 1M Search Reruns

Logs:

- `/tmp/step11_after_empty_rescan_fix_search_1m_local_run1.log`
- `/tmp/step11_after_empty_rescan_fix_search_1m_local_run2.log`

Observed metrics:

| Run | QPS | p99 | p95 | recall | Result |
| --- | --- | --- | --- | --- | --- |
| warmed run 1 | `610.7076` | `0.0402s` | `0.0379s` | `0.6862` | `:)` |
| warmed run 2 | `604.1857` | `0.0421s` | `0.0396s` | `0.6862` | `:)` |

Interpretation:

- Both warmed reruns stayed healthy and reproduced the same recall as the fresh run.
- Per the perf skill, the second warmed rerun is the number that should be used for comparison: `QPS=604.1857`, `recall=0.6862`.
- Relative to the reference baseline, warmed search remains materially below target on both throughput and recall even though the workflow itself now completes successfully.

## `vectors_scanned` Regression Check

Log: `/tmp/step11_after_empty_rescan_fix_vectors_scanned.log`

Key output:

```text
SPFreshVectorScan_17 ... vector_search: {partitions_scanned: 602, vectors_scanned: 55672, table_lookup_keys: 150, table_lookup_bytes: 462750, search: 25ms, table_lookup: 6ms, tikv_client_rpc_count: 2, tikv_client_rpc: 6.61ms}
```

Interpretation:

- `vectors_scanned=55672` is in the expected `~60k` band from the perf skill.
- This check does not show a write-path garbage explosion or obvious duplicate-vector accumulation after the incremental-write changes.
- Scan volume is therefore not the blocking issue for Step 11 sign-off on this branch.

## Existing 10M Remote Target

Log: `/tmp/step11_after_empty_rescan_fix_load_search_10m_remote.log`

Key output:

```text
pymysql.err.OperationalError: (2003, "Can't connect to MySQL server on '10.2.12.79' ([Errno 111] Connection refused)")
2026-04-11 23:05:01,037 TiDB | 2026-04-11T23:04:59.985468 Search Performance Test (10M Dataset, 768 Dim) tidb-spfresh-10m | 0.0 0.0 0.0 0.0 0.0 0 | x
```

Interpretation:

- The existing 10M target remains blocked by environment connectivity.
- No 10M product-level conclusion can be drawn from this run, because the benchmark failed before any data load or search work started.

## Post-Run Lifecycle Health

Command:

```bash
curl -s http://127.0.0.1:19000/debug/spfresh/incremental_lifecycle
```

Observed output after the successful 1M run and the two warmed reruns:

```json
[{"keyspace_id":1,"table_id":118,"index_id":1,"runtime_state":"running","base_snapshot_ts":465545911811964945,"applied_base_ts":465546792379875329,"global_resolved_ts":465546792379875329,"lag_seconds":1,"active_regions":1,"buffered_events":0,"buffered_bytes":0,"lease_expire_ts":465546805473968133,"last_error":null,"generation":1,"runtime_running":true}]
```

Interpretation:

- The runtime remained healthy after the benchmark sequence.
- `applied_base_ts == global_resolved_ts`, `buffered_events == 0`, and `last_error == null` show that the async incremental pipeline drained cleanly instead of collapsing into `NEEDS_REBUILD`.

## Fairness Note

This is not a full A/B/A comparison because only the current `support-vector-v2` revision was exercised in this report. What was actually run is:

1. one fresh 1M `load-search-1m-local`
2. two warmed `search-1m-local` reruns on the same loaded table
3. one `vectors_scanned` regression query
4. one exact `load-search-10m-remote` attempt

That is sufficient for the Step 11 workflow gate, and it satisfies the warmed-run requirement from the perf skill.

## Conclusion

Conclusion as of 2026-04-11:

- The Step 11 performance workflow is now reproducible and the end-to-end async incremental write path completes successfully on the 1M local benchmark.
- The operational correctness signals for the finished 1M run are healthy:
  - final barrier wait succeeds
  - warmed reruns succeed
  - `vectors_scanned` stays in the expected range
  - the lifecycle endpoint remains `running` with no buffered backlog and no recorded error
- However, this is still not a performance sign-off for launch:
  - warmed 1M QPS (`604.1857`) is materially below the reference warmed baseline (`~930`)
  - warmed 1M recall (`0.6862`) is materially below the reference baseline (`~0.9511`)
  - the required 10M target is still blocked by `10.2.12.79:9090` refusing connections

Minimal next step before any launch decision:

1. investigate the 1M QPS and recall regression on the inline incremental-write path
2. rerun the same Step 11 flow against a reachable 10M environment once the remote TiDB endpoint is restored

## Step12 Follow-up

Date: 2026-04-12

This section records the Step 12 investigation for the 1M-only regression called out above.
10M remained out of scope for this step.

### Historical bad run vs clean reruns

The original Step 11 artifact was real as a benchmark outcome, but it was not stable on a clean rerun:

| run | load_dur | qps | recall | note |
| --- | ---: | ---: | ---: | --- |
| Step 11 fresh `load-search-1m-local` | `2158.2342s` | `606.9539` | `0.6862` | `/tmp/step11_after_empty_rescan_fix_load_search_1m_local.log` |
| Step 11 warmed `search-1m-local` run 1 | `0.0s` | `610.7076` | `0.6862` | `/tmp/step11_after_empty_rescan_fix_search_1m_local_run1.log` |
| Step 11 warmed `search-1m-local` run 2 | `0.0s` | `604.1857` | `0.6862` | `/tmp/step11_after_empty_rescan_fix_search_1m_local_run2.log` |
| Step 11 `vectors_scanned` | - | - | - | `vectors_scanned = 55672`, `partitions_scanned = 602` |
| Clean rerun before code change: fresh | `2328.6349s` | `734.4398` | `0.9515` | clean local rerun on `c5f89c4a4` |
| Clean rerun before code change: warmed run 1 | `0.0s` | `747.8757` | `0.9515` | same loaded table |
| Clean rerun before code change: warmed run 2 | `0.0s` | `746.9835` | `0.9515` | same loaded table |
| Clean rerun before code change: `vectors_scanned` | - | - | - | `vectors_scanned = 59469`, `partitions_scanned = 644` |

That clean rerun ruled out a deterministic 1M search-path regression in the current source tree and shifted the investigation to a race-like benchmark artifact.

### Root Cause

The concrete invariant hole was in the worker lifecycle backlog accounting used by the
VectorDBBench barrier wait.

1. VectorDBBench advances past the incremental catch-up barrier once
   `global_resolved_ts >= barrier_ts && buffered_events == 0`.
2. Before the Step 12 fix, the worker lifecycle snapshot populated `buffered_events`
   only from the CDC row buffer, not from queued or in-progress SPFresh fixups.
3. SPFresh fixups are separate outstanding work. `Index::pending_fixup_count()`
   explicitly counts queued or in-progress fixups, and the SPFresh tests already show
   fixups can stay pending while an insert transaction is still open.
4. The pre-fix trace captured exactly that mismatch during 1M loading:
   - `2026-04-12T14:05:16+08:00`: `buffered_events=0`, `fixup_pending=6`
   - `2026-04-12T14:06:12+08:00`: `buffered_events=0`, `fixup_pending=18`
5. The bad Step 11 run still showed normal `vectors_scanned` (`55672`), so the low
   recall was not explained by a scan-width explosion or a different query plan.

Inference from those facts:

- The Step 11 `604 / 0.6862` result was most likely caused by the benchmark barrier
  observing `buffered_events == 0` before SPFresh fixups had fully converged, so the
  benchmark started measuring search against an index that had drained CDC rows but had
  not yet finished background fixup work.
- That explains why the bad result was severe, why it affected both recall and QPS, and
  why it did not reproduce as a stable regression on a clean rerun.

### Fix

The Step 12 code change keeps the solution minimal and local to the lifecycle contract:

- plumb `pending_fixups()` from `IndexIncrementalUpdater` through
  `IncrementalApply` and `SpfreshCdcSubscriptionTask`
- count pending fixups into lifecycle `buffered_events` so the existing barrier wait
  treats CDC buffer plus SPFresh fixups as one outstanding-work total
- add a focused unit test that verifies a task with `buffered_events=5` and
  `pending_fixups=3` reports `buffered_events=8`

Targeted red/green proof:

- with the old lifecycle aggregation restored locally, the new unit test failed with
  `left: 5`, `right: 8`
- with the fix restored, the same test passed, and the full
  `spfresh_incremental_lifecycle::tests` module passed

### Post-fix 1M Reruns

The required Step 12 post-fix reruns were executed on a fresh `step12-fix` playground
tag using the rebuilt release binary from this worktree.

| run | load_dur | qps | recall | note |
| --- | ---: | ---: | ---: | --- |
| Post-fix fresh `load-search-1m-local` | `2539.7187s` | `750.0242` | `0.9527` | `step12-fix` playground |
| Post-fix warmed `search-1m-local` run 1 | `0.0s` | `726.9978` | `0.9527` | same loaded table |
| Post-fix warmed `search-1m-local` run 2 | `0.0s` | `720.3962` | `0.9527` | same loaded table |
| Post-fix `vectors_scanned` | - | - | - | `vectors_scanned = 59522`, `partitions_scanned = 645` |

### Residual Gap

- The recall collapse is resolved in the Step 12 reruns:
  - fresh recall improved from `0.6862` to `0.9527`
  - warmed recall improved from `0.6862` to `0.9527`
- Warmed QPS also improved materially versus the Step 11 bad run:
  - warmed run 2 improved from `604.1857` to `720.3962` (`+19.2%`)
- However, this is still not a full performance sign-off against the older `~930`
  warmed reference baseline from the perf skill.
- The remaining gap is now a pure warmed-search QPS gap with recall and scan width both
  back in the expected range, so the smallest next step is a separate warmed-search
  performance study rather than another incremental correctness or visibility fix.

## Step13 Follow-up

Date: 2026-04-12

Step 13 targeted the remaining 1M fresh-load regression directly. The goal was not
another investigation pass; it was to stop the load path from collapsing back into a
quasi-synchronous loop while keeping the Step 12 recall/scan-width recovery intact.

### Final Fix Set

The final working fix spans the benchmark harness plus one worker default:

1. `~/projects/VectorDBBench` now fills each TiDB insert transaction up to the
   SPFresh incremental per-txn cap before sharding across worker threads. This
   stops the harness from producing a stream of underfilled 50-row commits.
2. `~/projects/VectorDBBench` load-time backpressure now keeps track of the
   worker-reported backlog floor, and the final relief threshold is held at
   `8k rows / 32 MiB` so the harness asks for relief before the worker reaches
   its hard buffer limit.
3. `components/cloud_worker/src/spfresh_incremental_lifecycle.rs` widens the
   bootstrap incremental updater budget from `4096 events / 16 MiB / 1024
   events-per-commit / 4 MiB-per-commit` to `16384 / 128 MiB / 4096 / 16 MiB`.

Relevant commits:

- `VectorDBBench/support-spfresh`
  - `2033573 tidb: relax spfresh load backpressure barriers`
  - `edaac02 tidb: preserve spfresh backlog headroom`
  - `66ce17b tidb: fill spfresh insert txns before sharding`
  - `917f797 tidb: widen spfresh load backlog headroom`
  - `e3a375d tidb: keep spfresh load relief below worker budget`
- `support-vector-v2`
  - `6c45c5b50 cloud_worker: widen spfresh incremental burst budget`
  - `f6ab72092 cloud_worker: grow spfresh incremental byte budget`

One intermediate setting was intentionally discarded: a `12k` harness threshold
looked good early in the run, but it still hit `buffer_budget_exceeded` around the
`700k-800k` range. The final `8k` threshold was chosen because it preserved the
async load behavior while staying under the worker's hard budget in a full 1M run.

### Step 13 1M Reruns

Logs:

- fresh: `/tmp/step13_budget3_load_search_1m_local.log`
- warmed run 1: `/tmp/step13_budget3_search_1m_local_run1.log`
- warmed run 2: `/tmp/step13_budget3_search_1m_local_run2.log`
- warmed run 3 (extra confirmation): `/tmp/step13_budget3_search_1m_local_run3.log`
- `vectors_scanned`: `/tmp/step13_budget3_vectors_scanned.log`

Observed metrics:

| run | insert_dur | optimize_dur | load_dur | qps | recall | note |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Step 13 fresh `load-search-1m-local` | `919.4215s` | `21.0693s` | `940.4908s` | `591.9668` | `0.9512` | one load-time relief wait |
| Step 13 warmed `search-1m-local` run 1 | `0.0s` | `0.0s` | `0.0s` | `580.0100` | `0.9512` | same loaded table |
| Step 13 warmed `search-1m-local` run 2 | `0.0s` | `0.0s` | `0.0s` | `594.4798` | `0.9512` | same loaded table |
| Step 13 warmed `search-1m-local` run 3 | `0.0s` | `0.0s` | `0.0s` | `589.5536` | `0.9512` | extra warmed confirmation |
| Step 13 `vectors_scanned` | - | - | - | - | - | `vectors_scanned = 58431`, `partitions_scanned = 639` |

### What Improved

- The 1M fresh import regression is fixed:
  - `insert_duration` dropped from `2535.6975s` to `919.4215s` (`-63.7%`)
  - `load_duration` dropped from `2539.7187s` to `940.4908s` (`-63.0%`)
  - `optimize_duration` rose only to `21.0693s`, which is still a short final
    async tail instead of the load path doing the waiting inline
- The load path is no longer dominated by coarse backpressure waits:
  - Step 12 post-fix run: `333` load-time waits, about `1797.5s` total
  - Step 13 final run: `1` load-time wait, about `16.0s` total
- Recall stayed healthy after the performance fix:
  - Step 12 fresh `0.9527` -> Step 13 fresh `0.9512`
  - warmed recall remained `0.9512` across all reruns
- Scan width stayed in the expected band:
  - Step 12 `vectors_scanned = 59522`
  - Step 13 `vectors_scanned = 58431`

### Residual Gap

- Step 13 closes the fresh-load regression that motivated this phase: the
  foreground load is back in the ~15 minute range, and the remaining
  `optimize()` wait is a short async catch-up tail.
- Warmed search QPS does **not** recover to the Step 12 warmed band
  (`~720-727`) or the older historical `~930` reference:
  - warmed run 2 moved from `720.3962` to `594.4798` (`-17.5%`)
- Because recall and `vectors_scanned` both remain normal, the evidence here
  points to a separate warmed-search throughput gap rather than another load-path
  consistency bug. That statement is an inference from the Step 13 reruns, not a
  proved root cause analysis.

## Step14 Follow-up

Date: 2026-04-13

Step 14 focused only on the residual warmed-search QPS gap left after Step 13.
The purpose was to answer a narrower question: can the gap be recovered by
changing the VectorDBBench-side incremental load shape without undoing the Step
13 fresh-load recovery?

### Experiment Sequence

1. `2x250` medium-batch split with the old `6k rows / 24 MiB` threshold failed
   around the `800k` mark.
   - Just before the failure, the harness still saw `pending_rows` around
     `6010-6404` while the lifecycle endpoint reported only `~4404-4511`
     `buffered_events`.
   - After failure, `/debug/spfresh/incremental_lifecycle` for the same table
     showed `buffered_events = 16402`, `buffered_bytes = 51052544`, and
     `last_error = incremental runtime requires rebuild: buffer_budget_exceeded`.
   - That evidence narrows one real problem: the client-side pending-row estimate
     can get too far ahead of the worker's stale lifecycle snapshot, so pure
     threshold checking underestimates real backlog.
2. A pure threshold rollback to `4k / 16 MiB` avoided the immediate rebuild, but
   it reintroduced quasi-synchronous load behavior and was therefore discarded.
   - First `100k` rows took `164s`, versus `~89-90s` in the earlier `6k/24 MiB`
     and Step 13 runs.
   - In the first `~5m24s`, the run only reached `192500` rows and already spent
     `156.2s` across `41` load-time relief waits.
3. The smallest logic correction was then applied in the harness only:
   - restore the threshold to `6k / 24 MiB`
   - keep the `2x250` medium-batch split
   - trigger relief not only when `buffered_events >= max_pending_rows`, but also
     when local `pending_rows` materially outrun the lifecycle-reported backlog
4. A more aggressive `4x125` split was tested after that to see whether moving
   closer to the older small-commit shape would finally recover warmed QPS.

### Step 14 Safe Candidate: `2x250` + stale-backlog guard

Logs:

- fresh: `/tmp/step14_qps250d_load_search_1m_local.log`
- warmed run 1: `/tmp/step14_qps250d_search_1m_local_run1.log`
- warmed run 2: `/tmp/step14_qps250d_search_1m_local_run2.log`
- `vectors_scanned`: `/tmp/step14_qps250d_vectors_scanned.log`

Results:

| Run | insert_duration | optimize_duration | load_duration | QPS | recall | Notes |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Step 14 safe fresh `load-search-1m-local` | `1506.4909s` | `4.0675s` | `1510.5583s` | `588.2869` | `0.9525` | `162` load-time waits, about `634.8s` total |
| Step 14 safe warmed `search-1m-local` run 1 | `0.0s` | `0.0s` | `0.0s` | `585.5621` | `0.9525` | same loaded table |
| Step 14 safe warmed `search-1m-local` run 2 | `0.0s` | `0.0s` | `0.0s` | `603.8283` | `0.9525` | same loaded table |
| Step 14 safe `vectors_scanned` | - | - | - | - | - | `vectors_scanned = 58544`, `partitions_scanned = 644` |

What this means:

- The stale-backlog guard does solve one concrete failure mode: it keeps the
  `2x250` run from reproducing the earlier `buffer_budget_exceeded` rebuild.
- It does **not** recover the warmed QPS gap:
  - Step 13 warmed best: `594.4798`
  - Step 14 safe warmed best: `603.8283`
  - Step 12 warmed baseline: `~720-727`
- Load also remains materially slower than Step 13:
  - Step 13 fresh `load_duration = 940.4908s`
  - Step 14 safe fresh `load_duration = 1510.5583s`
- Because recall (`0.9525`) and `vectors_scanned` (`58544`) remain normal, this
  safe candidate establishes an upper bound for the harness-side load-shape axis:
  on this axis, the best verified warmed QPS stays only in the low `600s`.

### More Aggressive Probe: `4x125` + stale-backlog guard

Log:

- fresh probe: `/tmp/step14_qps125_pilot_load_search_1m_local.log`

Result:

| Run | insert_duration | optimize_duration | load_duration | QPS | recall | Notes |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Step 14 aggressive fresh probe | `1383.7754s` | `4.0223s` | `1387.7977s` | `540.4194` | `0.6896` | first `100k` in `146s`, but recall collapsed |

What this means:

- Moving further toward smaller commits does not give a usable trade-off.
- Fresh load improves versus the safe `2x250` candidate, but recall collapses
  from `~0.95` to `0.6896`, so this variant is not acceptable.

### Step 14 Conclusion

- The warmed-QPS gap is now narrowed to a clear, testable range:
  - VDBBench-side load-shape tuning can either
    - stay safe on recall/scan width and only reach warmed `~586-604 QPS`, or
    - push to smaller commits and break recall badly before reaching the Step 12
      warmed band
- Therefore, no acceptable minimal fix was found on the benchmark-harness load
  batching/backpressure axis alone.
- The closest verified safe upper bound from this phase is:
  - warmed QPS `603.8283`
  - recall `0.9525`
  - `vectors_scanned = 58544`
  - fresh `load_duration = 1510.5583s`
- This is still well below the Step 12 warmed `~720-727` band, so the remaining
  bottleneck likely lies on a different axis than the harness-side batching
  changes explored here. That statement is an inference from the Step 14 reruns,
  not a separately proved root cause.
