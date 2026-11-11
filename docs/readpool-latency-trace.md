# Read-pool latency diagnostics

Diagnostic image based on the tested PR #6763 commit
`88af9ed6ec57deb2a0a3432e2f63c9e8faa5fcc9`. Enable with
`TIKV_READPOOL_LATENCY_TRACE=1` in the TiKV process environment, then restart.
No scheduling, yield, or CPU-budget policy is changed.

`tikv_readpool_trace_duration_seconds` is a histogram with `keyspace`,
`task_type`, and `stage` labels. Relevant task types are `1` (DAG select),
`4` (KV Get), `5` (batched Get command), and `8` (RPC stream); `0` means no
admission metadata. RPC request/response streams share type `8`.

| Stage | Observation |
| --- | --- |
| `queue_wait` | Enqueue to dispatch, once per dispatch |
| `gate_retry_overlap` | Part of that interval overlapping observed gate Pending retry windows |
| `queue_outside_gate_retry` | Queue wait outside those observed windows |
| `poll_cpu`, `poll_wall` | CPU and wall time of one task poll |
| `max_checkpoint_gap` | Longest wall-time segment between time-slice checks, including poll boundaries |
| `yield_check_overrun` | Largest excess over the configured time slice at an exhausted check, per poll with such a check |
| `aggregation_total`, `aggregation_max_batch` | Total and longest synchronous aggregation batch within a poll that performed aggregation |

`tikv_readpool_trace_events_total` counts `time_slice_check`,
`time_slice_exhausted`, and `gate_history_miss`. Exhaustion is the decision to
request rescheduling, not proof that a worker ran a different tenant next.

Compare the victim's queue histograms and the offender's poll/checkpoint/agg
histograms under PointGet and scan. For example, use histogram sums/counts for
means and `histogram_quantile` for percentiles, preserving the keyspace and task
type labels. A long aggregation batch and checkpoint gap support delayed
cooperative yielding; long waits overlapping gate retry windows support budget
pressure. Gate overlap is not exclusive causal gate time: worker contention can
overlap it, and the residual includes unobserved gate intervals and scheduling.
The gate history keeps 8192 merged intervals; waits older than retained history
increment `gate_history_miss` and omit the two overlap histograms.

These are per-poll/per-dispatch distributions, not correlated SQL traces; do
not add their percentiles to reconstruct SQL P99. Instrumentation adds timing,
histogram, and gate-history work, so compare modes using the same instrumented
image and keep the original uninstrumented results separate.
