# Local compaction admission

A live CSE store observes CPU pressure and compaction demand to propose a
local concurrency limit (`K`). The limit starts at zero and cannot exceed
`rocksdb.max-background-jobs`, which remains the total Store compaction
concurrency limit (`N`). `dry-run` observes the policy using legacy placement.
`enforce` prefers local execution for eligible rewrites while a local slot is
available. Otherwise the rewrite waits for an accepting worker. Pending
descriptors hold neither request buffers nor execution slots.

The feature is off by default. To enable observation:

```toml
[kvengine.local-compaction-admission]
mode = "dry-run"
```

## Admission policy

- **Grow by one slot** when demand exceeds the proposed local capacity,
  5-second CPU pressure is below the critical threshold (default 70%), and
  60-second pressure is below the stressed threshold (default 40%). Missing
  CPU or demand data blocks growth.
- **Observe for 120 seconds before growing again.** In `dry-run`, waiting and
  locally running eligible compactions must together exceed `K`, and observation
  starts when `K` increases. In `enforce`, eligible waiters must exceed the free
  local slots implied by `K`. Only time with actual local execution at the new
  limit counts; idle gaps and late starts from an older limit add no credit.
- **Reset `K` to zero** if 5-second CPU pressure stays above the critical
  threshold for five consecutive seconds, even during observation. After a
  retreat, the delay before growth can resume starts at 120 seconds and doubles
  on repeated retreats, up to 16 minutes. The controller also resets `K` after
  120 seconds with no eligible waiting or active work.
- In `enforce`, the Store's memory high-water mark and critical disk-space
  check veto new local admissions and policy growth. Admissions also wait until
  both observations are available. Already-admitted work runs through cleanup.

## Placement and retry

| Work | Enforced placement |
| --- | --- |
| Row L0/L1+ and major, destroy range, truncate, trim, vector update, FTS index add | Metadata-only cases proceed on the Store. File rewrites use admission, including mixed cases discovered during input selection. |
| Columnar conversion and rewrites, FTS build and merge | Use admission. |
| Lock/extra CF file GC, columnar clear, FTS index drop and metadata cleanup | Run on the Store within `N`, without consuming `K`. |
| Native BR and embedded engines | Use their existing compaction clients and placement. |

Compaction workers are checked at `/readyz`; registration alone is insufficient.
Mixed jobs can reserve capacity during input selection, but only actual
rewrites contribute local execution evidence.
Rejections and incompatibility return the shard to pending work. Retrying a
rejected remote task locally requires both configured fallback and an
available local admission. A lost reply that might hide ongoing worker
execution retains its total slot even if the shard becomes obsolete. Keep
workers warm: shared demand and reconciliation of uncertain work are separate
prerequisites for scale to zero.

## Compaction observation

The controller publishes gauges with the prefix `tikv_server_local_compaction_`:

| Metric suffix | What it shows |
| --- | --- |
| `proposed_limit` | Current policy limit (`K`), applied to new admissions in `enforce` subject to the pressure checks above. |
| `decision` | Latest policy decision: the current `reason` series has value `1`. |
| `cpu_pressure_ratio` | Process CPU usage as a fraction of the effective CPU capacity captured at startup, for `window="5s"` and `window="60s"`. |
| `cpu_sample_age_seconds` | Age of the latest CPU sample. |
| `overdue_jobs` | Local and remote jobs that have occupied a runner slot for at least `kvengine.compaction-running-timeout` (default `5m`). Queue time is excluded. |

The overdue count is diagnostic and does not affect admission. `NaN` indicates
an unavailable observation. Per-pool demand signals for on-demand TiKV worker
scaling are planned for a later change.
