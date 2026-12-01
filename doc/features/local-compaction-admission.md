# Local compaction admission

A live CSE store observes CPU pressure and compaction demand to propose a
local concurrency limit (`K`). The limit starts at zero and cannot exceed
`rocksdb.max-background-jobs`. Both `dry-run` and `enforce` are observation-only:
neither changes compaction placement or concurrency.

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
  local slots implied by `K`, and observation starts when a local compaction
  starts in the added slot.
- **Reset `K` to zero** if 5-second CPU pressure stays above the critical
  threshold for five consecutive seconds, even during observation. After a
  retreat, the delay before growth can resume starts at 120 seconds and doubles
  on repeated retreats, up to 16 minutes. The controller also resets `K` after
  120 seconds with no eligible waiting or active work.

## Compaction observation

The controller publishes gauges with the prefix `tikv_server_local_compaction_`:

| Metric suffix | What it shows |
| --- | --- |
| `proposed_limit` | Current proposed local concurrency limit (`K`). |
| `decision` | Latest policy decision: the current `reason` series has value `1`. |
| `cpu_pressure_ratio` | Process CPU usage as a fraction of the effective CPU capacity captured at startup, for `window="5s"` and `window="60s"`. |
| `cpu_sample_age_seconds` | Age of the latest CPU sample. |
| `overdue_jobs` | Local and remote jobs that have occupied a runner slot for at least `kvengine.compaction-running-timeout` (default `5m`). Queue time is excluded. |

The overdue count is diagnostic and does not affect admission. `NaN` indicates
an unavailable observation. Per-pool demand signals for on-demand TiKV worker
scaling are planned for a later change.
