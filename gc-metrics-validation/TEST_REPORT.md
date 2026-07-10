# GC metrics validation test report

This report summarizes the local validation for the GC metric enhancement in
PR #5538. It covers one positive validation run with the current branch CSE
binary and one negative regression run with the 2603 CSE binary that doesn't
include the metric enhancement.

## Executive summary

The validation result is positive. The current branch passed the full
end-to-end GC metrics validation, and the 2603 CSE binary failed the same
validation at the expected metric assertions. This confirms that the validation
flow can distinguish the enhanced branch from a build without the new metric
behavior.

- Current branch CSE result: passed.
- 2603 CSE regression result: failed as expected.
- Cluster bootstrap, SQL workload, and PD GC state control worked in both
  runs.
- The 2603 run didn't expose `tikv_raftstore_keyspace_gc_safe_points`.
- The 2603 run still exposed the legacy
  `tikv_gcworker_autogc_safe_point` metric.

## Scope

The test exercises the default local validation flow in
`gc-metrics-validation/run-validation.sh`. The flow starts a TiDB-X cluster,
writes different amounts of data into two keyspaces, advances PD GC safe
points, scrapes TiKV metrics, and verifies the metric contract.

The default scenario validates these behaviors:

- `keyspace1` remains below the `1MiB` storage-size threshold.
- `keyspace2` reaches or exceeds the `1MiB` storage-size threshold.
- TiKV exposes `tikv_raftstore_keyspace_gc_safe_points` only for the keyspace
  that reaches the threshold.
- The exposed per-keyspace GC safe point matches the value returned by the PD
  GC control path, with a small integer rounding tolerance for Prometheus text
  exposition.
- The legacy null-keyspace metric
  `tikv_gcworker_autogc_safe_point` remains present.
- TiKV doesn't expose `<unknown_...>` keyspace labels for the checked metric
  set.
- PD GC states exist for both test keyspaces, are nonzero, and match the
  values advanced by the validation flow.

The playground-backed flow starts Prometheus and Grafana for manual
inspection. The automated assertions still scrape TiKV `/metrics` directly and
don't cover stale cleanup, Prometheus server ingestion, Grafana dashboard
rendering, or the larger `50MiB` validation mode.

## Environment

The validation ran on July 9, 2026, from the PR #5538 validation worktree. The
current branch was `wfxr/pick-gc-metrics-enhancement`.

The positive run used the current-branch CSE TiKV build identified by this
version output:

- Release version: `8.5.4+branch-wfxr.pick-gc-metrics-enhancement`.
- Edition: `Cloud Storage Engine`.
- Git commit hash: `dbaac82f2699537a3f1095de3c7ceb0d6bcb339c`.
- Git branch: `wfxr.pick-gc-metrics-enhancement`.
- Build time: `2026-07-09 07:08:20` UTC.

The negative regression run used 2603 release worktree binaries identified by
these version outputs:

- TiKV release version: `26.3.2`.
- TiKV edition: `Cloud Storage Engine`.
- TiKV git commit hash: `f4965196bccc858400adbad7036d28e575ca1d15`.
- TiKV branch: `release-nextgen-202603`.
- TiDB release version: `CLOUD.202603.3-4-g77cb1da217`.
- TiDB git commit hash: `77cb1da2176329002361089e0964c0f0ac165586`.
- TiDB branch: `release-nextgen-202603`.
- PD release version: `v26.3.2`.
- PD git commit hash: `b7828f1f0871b6adefcaba102cc36f2793ec0f73`.
- PD branch: `release-nextgen-202603`.

## Procedure

Both runs used the same validation scenario. Only the component versions
changed between the positive and negative runs.

The flow performs these actions:

1. Start a local PD process.
2. Start one local TiKV process with CSE enabled.
3. Start TiKV worker, the `SYSTEM` TiDB, the `keyspace1` TiDB, Prometheus, and
   Grafana through `tiup playground --mode tidb-x`.
4. Start one additional TiDB process bound to `keyspace2`.
5. Write `262144` bytes into `keyspace1`.
6. Write `2097152` bytes into `keyspace2`.
7. Advance PD GC safe points for both keyspaces by using `pd-gcctl`.
8. Scrape TiKV metrics from `/metrics`.
9. Run `scripts/verify-metrics.py` against the metrics and PD GC state
    outputs.
10. Stop the local validation cluster unless `KEEP_CLUSTER=1` is set.

The positive run used the default command:

```bash
./gc-metrics-validation/run-validation.sh
```

The negative regression run used the same entry point with `TIKV_BIN`,
`TIDB_BIN`, and `PD_BIN` set to the 2603 binaries identified in the
environment section.

## Positive validation result

The current branch passed the default validation flow. The run used TiKV commit
`dbaac82f2699537a3f1095de3c7ceb0d6bcb339c`, which matches the current branch
HEAD and the release binary used for the positive run.

The positive run produced these key observations:

- `report.json` had `passed: true`.
- `keyspace2` storage size was `2382512` bytes, which is greater than the
  `1048576` byte threshold.
- `keyspace1` storage size was `337008` bytes, which is below the threshold.
- `tikv_raftstore_keyspace_gc_safe_points` was present for `keyspace2`.
- `tikv_raftstore_keyspace_gc_safe_points` was absent for `keyspace1`.
- The expected large-keyspace GC safe point was
  `467555735488954369`.
- The observed metric value was `467555735488954400`.
- The observed delta was `31`, which is within the configured rounding
  tolerance of `1024`.
- The legacy metric `tikv_gcworker_autogc_safe_point` was present.
- No unknown keyspace labels were observed.
- PD GC states matched the safe points returned by the validation flow.

This result validates the expected metric behavior introduced by PR #5538 for
the default local scenario.

## Negative regression result

The 2603 CSE binary failed the same validation flow with exit code `1`. This is
the expected result for a binary that doesn't include the current branch metric
enhancement.

The failed run still completed the cluster bootstrap, workload generation, and
PD GC control path. The failure was isolated to metric assertions:

- `pd_gc_state_present_for_keyspace1` passed.
- `pd_gc_state_present_for_keyspace2` passed.
- `pd_gc_safe_point_matches_expected_for_keyspace1` passed.
- `pd_gc_safe_point_matches_expected_for_keyspace2` passed.
- `large_keyspace_gc_safe_point_present` failed with `sample_count: 0`.
- `large_keyspace_gc_safe_point_matches_expected` failed with
  `observed: []`.
- The top-level report field was `passed: false`.

The latest negative-run artifact is available at
[`output/report.json`](output/report.json). The metric scrape is available at
[`output/metrics.txt`](output/metrics.txt).

The sampled TiKV server info proves that the negative run used the 2603 TiKV
binary:

```text
tikv_server_info{hash="f4965196bccc858400adbad7036d28e575ca1d15",version="v26.3.2"} 1783591859
```

The 2603 run exposed the legacy GC safe point metric:

```text
tikv_gcworker_autogc_safe_point 0
```

The 2603 run also exposed keyspace-size samples with `keyspace_id` labels:

```text
tikv_keyspace_size_bytes{keyspace_id="1",storage_class="standard",type="used"} 2385669
tikv_keyspace_size_bytes{keyspace_id="16777214",storage_class="standard",type="used"} 340165
tikv_keyspace_size_bytes{keyspace_id="2",storage_class="standard",type="used"} 340165
```

No `tikv_raftstore_keyspace_gc_safe_points` samples were present in the 2603
metrics scrape.

## Conclusion

The validation package is suitable for local verification of the GC metrics
enhancement. It passes with the current branch CSE binary and fails with the
2603 CSE binary in the expected way. The negative run shows that the validation
failure is caused by missing enhanced metrics, not by cluster startup, SQL
load, or PD GC safe point control.

The current evidence supports using `gc-metrics-validation/run-validation.sh`
as the primary local regression check for PR #5538 before review or merge.
