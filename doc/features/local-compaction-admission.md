# Local compaction admission in observation mode

The live CSE store can publish a proposed local compaction concurrency limit,
`K`. It starts at zero and cannot exceed `rocksdb.max-background-jobs`. Neither
`K` nor any veto changes placement, retries, or the legacy compaction slots.
Embedded and restore engines do not run the observer.

The feature is off by default. To opt in, add the following to the store
configuration and restart. The two positive durations below are **examples**,
not defaults. Set them using the warm store's foreground read P999 and the
longest normal interval without a successful compaction while work is waiting.

```toml
[kvengine.local-compaction-admission]
mode = "observe"
read-p999-budget = "50ms"
stall-timeout = "5m"
```

- CPU pressure uses cumulative process CPU time divided by elapsed monotonic
  time and effective cores, including fractional quotas. Missing, replayed,
  reset, or resized samples cannot bridge an evidence gap. Use a resource
  control collection interval of at most one second. Resource control itself
  may be disabled.
- The CPU thresholds are `resource-control.severity-threshold-stressed`
  (default 40%) and `resource-control.severity-threshold-critical` (default 70%).
  Both can be changed online and apply even when resource control is disabled.
- The observer reports `critical_confirming` when a fresh 5-second CPU pressure
  reading is strictly above the critical threshold. After five continuous
  seconds above it, the observer reports `critical` and resets `K` to zero,
  including during probe observation. A reading at or below the threshold,
  a sampling gap, or a change to the critical threshold resets confirmation.
- Increasing `K` by one requires the 5-second pressure to be strictly below the
  critical threshold and the 60-second pressure to be strictly below the
  stressed threshold. Otherwise, with both windows available and no critical
  confirmation in progress, the observer reports `stressed` and holds `K`.
  Growth also requires passing safety checks and more eligible waiters than
  free local slots.
  Only a real local start in the added slot begins its 120-second observation.
  Remote success alone cannot exercise a probe. An idle store discards the
  proposal after 120 seconds with neither eligible waiting nor active work.
  After a retreat, retry delays start at 120 seconds and double up to 16 minutes.
- The read veto uses the last roughly 10 seconds of local transactional Get,
  BatchGet, and Scan completions, with the existing RPC histogram bucket
  boundaries. P999 is the **upper bound** of the bucket containing the nearest
  rank. Account for this granularity when picking the budget. No reads is a
  valid observation; an incomplete or reset window is not.
- The runner can certify ordinary row rewrites without dispatch, and excludes
  known metadata-only moves and required-local operations. Waiters whose
  eligibility is not established by the bounded snapshot do not count toward
  expansion, and such a queue is not treated as known empty. All actual
  scheduled operations that reach the compaction client are observed, including
  real local fallback starts.

## Canary checklist

1. On a warm store, record foreground read latency and errors, eligible
   compaction backlog, and compaction completion rate under representative load.
2. Enable `observe` with budgets derived from that run. Scrape
   `tikv_server_local_compaction_{proposed_limit,cpu_pressure_ratio,cpu_sample_age_seconds,foreground_read_p999_seconds,decision}`
   alongside the existing CPU, gRPC, and compaction metrics. `NaN` means the
   observation is missing; a real zero is not missing. The decision reason is
   the series with value 1.
3. Compare with the matched warm baseline. Confirm sustained critical CPU
   pressure causes a retreat, latency/storage/progress vetoes block growth, and
   a proposed probe without an actual local start does not earn another slot.
   Shadow metrics describe the unchanged legacy execution mix, not the
   throughput of enforced `K`.
