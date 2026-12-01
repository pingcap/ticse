# Local compaction admission

The live CSE store can publish a proposed local compaction concurrency limit,
`K`. It starts at zero and cannot exceed `rocksdb.max-background-jobs`. Neither
`K` nor any veto changes placement, retries, or the legacy compaction slots.
Embedded and restore engines do not run the admission controller.

The feature is off by default. Both `dry-run` and `enforce` run the controller
and the compaction watchdog. `enforce` uses actual local starts to evaluate
growth, but logs a startup warning because it does not enforce the proposed
limit yet. To opt in to `dry-run`, add the following to the store configuration
and restart. The positive `kvengine.compaction-running-timeout` defaults to
five minutes.

```toml
[kvengine]
compaction-running-timeout = "5m"

[kvengine.local-compaction-admission]
mode = "dry-run"
```

- CPU pressure uses cumulative process CPU time divided by elapsed monotonic
  time and the effective CPU quota captured at startup, including fractional
  quotas. Changes to the CPU quota require a server restart for the controller
  to use the new quota. Both pressure readings become unavailable once the
  latest sample is more than two collection intervals old. If the gap between
  samples is at most five collection intervals, a new sample can immediately
  restore readings that have enough retained history. A longer gap clears
  the history when sampling resumes. Replayed samples and CPU counter resets
  also clear the history.
  The monitor keeps all samples in the last 60 seconds plus the sample at or
  immediately before that cutoff. Use a resource control collection interval
  of at most one second. Resource control itself may be disabled.
- The CPU thresholds are `resource-control.severity-threshold-stressed`
  (default 40%) and `resource-control.severity-threshold-critical` (default 70%).
  Configure thresholds as fractions (`0.4` and `0.7` for the defaults).
  Startup validates the resource-control configuration even when resource
  control and compaction observation are disabled. The thresholds must satisfy
  `0 < stressed < critical < exhausted < 1` and can also be changed online.
- The controller reports `critical_confirming` when a fresh 5-second CPU pressure
  reading is strictly above the critical threshold. After five continuous
  seconds above it, the controller reports `critical` and resets `K` to zero,
  including during the growth observation window. A confirmed episode is
  retained across polls even if CPU pressure recovers. A reading at or below
  the threshold, a gap of more than two collection intervals, or a critical
  threshold change breaks ongoing confirmation.
- Increasing `K` by one requires the 5-second pressure to be strictly below the
  critical threshold and the 60-second pressure to be strictly below the
  stressed threshold. Otherwise, with both windows available and no critical
  confirmation in progress, the controller reports `stressed` and holds `K`.
  In `dry-run`, the sum of eligible waiters and locally executing eligible
  compactions must exceed `K`. Running local work counts even if the queue is
  empty. The `observing_proposal` decision blocks further growth until 120
  seconds after the last increase, even when all compactions run remotely.
  In `enforce`, the waiting count must exceed the free local slots, and the
  120-second observation begins only when a local task starts in the added slot.
  An idle store discards the proposal after 120 seconds with neither eligible
  waiting nor active work. Work that ends between polls restarts that timer
  even if it fails.
  After a retreat, retry delays start at 120 seconds and double up to 16 minutes.
- The runner counts all runnable waiters in its bounded queue scan. Until
  workload estimation is available, even metadata-only move-downs can justify
  proposing a slot. A queue beyond the inspection budget cannot establish
  that the store is idle.
- `tikv_server_local_compaction_overdue_jobs` counts local and remote jobs
  that have occupied a runner slot for at least the configured running timeout.
  The clock starts at dispatch; time spent pending is excluded. The job counts
  until the runner processes its result, even if `Clear` has made that result
  obsolete. `NaN` means the runner snapshot is unavailable. The count is
  diagnostic and does not affect `K`, cancel jobs, or release slots.

## Canary checklist

1. On a warm store, record the effective CPU thresholds, foreground read
   latency and errors, eligible compaction backlog, and compaction completion
   rate under representative load. Compare periods with stable CPU capacity.
2. Enable `dry-run`. Scrape the `tikv_server_local_compaction_*` gauges alongside
   the existing CPU, gRPC, and compaction metrics. `NaN` means the observation
   is missing; a real zero is not missing. The decision reason is the series
   with value 1.
3. Compare with the matched warm baseline. Confirm sustained critical CPU
   pressure causes a retreat, and growth requires sufficient demand and at
   least 120 seconds between increases. Use the overdue job count to diagnose
   long-running compactions separately. Dry-run proposals reflect the CPU
   headroom, waiting work, and local execution observed under legacy placement.
   They do not establish how much local concurrency the store can sustain.
