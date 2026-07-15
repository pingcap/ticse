# YATP Simulator

`yatp-sim` is a command-line tool that generates controlled workloads on a real
YATP read pool. Its primary use is to run the same workload with keyspace fair
scheduling enabled and disabled.

The tool expands configured keyspace groups, submits CPU-consuming task futures
through `ReadPoolHandle`, and runs every task in cooperatively scheduled slices.
It supports:

- the real keyspace-fair and regular multilevel YATP queues;
- open-loop and closed-loop arrivals;
- independent concurrency for every keyspace and task class;
- CPU work and synchronous blocking inside each task slice;
- deterministic jitter for task, slice, and blocking durations; and
- draining or cooperative cancellation when generation stops;
- a configurable idle cooldown before the read pool shuts down;
- production `KeyspaceMetrics` collection for YATP-internal measurements; and
- periodic terminal statistics plus standalone HTML and JSON reports.

## Quick start

Run the example workload with keyspace fairness enabled:

```bash
cargo run -p yatp-sim --release -- \
  --config configs/fairness-on.toml
```

Run the same workload with keyspace fairness disabled:

```bash
cargo run -p yatp-sim --release -- \
  --config configs/fairness-off.toml
```

Run the complete symmetric fair/legacy matrix from one base workload:

```bash
cargo run -p yatp-sim --release -- \
  --config configs/fairness-on.toml \
  --paired-matrix
```

The matrix runner creates both `fair-global` and `legacy-global` configurations
from each shared scenario. A unit test normalizes the two mode-specific fields
and fails if any other parameter differs. Individual reports plus
`paired-index.json` and a side-by-side `paired-report.html` are written under
`target/yatp-sim/matrix/`. The paired summary includes victim and offender QPS,
P95/P99, combined QPS, task CPU, QPS/core, CPU-cap ratio, lifecycle counts,
token retry/wait totals, request timeouts, and fair-queue wait. It also reports
victim P95/P99 from the workload phase in which the configured `noisy/burst`
runtimes are active, so quiet portions of the full measurement do not hide
burst-time tail latency. Each mode is also compared with its own 100 ms refill
baseline.

The two example workloads are identical except for the fairness switch and
their output file names:

```toml
[read-pool.keyspace-fairness]
enabled = true # false selects the regular multilevel queue
```

Use release mode for scheduling experiments. The simulator performs real CPU
work, and debug-build overhead can distort workloads with short slices.

To create another workload, copy either example, change the keyspace groups and
task fields, and keep all non-fairness fields identical when comparing the two
queue modes.

The built-in matrix covers max CPU `3.6/2.8/2.0/1.6`, refill interval
`100/50/20/10/5/1ms`, admission/runtime allocation interval
`1000/250/50/1us`, burst window `20/50/100/200ms`, and `2/32/128` keyspaces.
It also contains enforcement and dry-run pairs. Refill sweeps keep the burst
window at `100ms`; burst sweeps retain a refill interval no larger than the
smallest burst window.

Each run prints one interval summary per `stats-print-interval`, followed by an
aggregate run summary after the workload finishes, and writes:

- a standalone HTML report to `report-path`; and
- a machine-readable JSON report to `summary-path`.

Task rows in each terminal summary start with `[keyspace/task]`, are
column-aligned, and include whole-task latency average (`task_lat_avg`) and P99
(`task_lat_p99`) for tasks completed during that interval. Latency uses `us`,
`ms`, or `s` according to its magnitude and is `N/A` when the interval has no
completed latency samples. A task whose configured start time has not reached
the interval is omitted instead of being printed as an all-zero row.
The interval header contains the rounded capture time and total CPU cores from
`KeyspaceMetrics`, such as `[15s] total_cpu_cores=4`; warmup intervals
additionally include the `(WARMUP)` marker.

The final run summary divides the configured duration at every task start and
end boundary. The resulting `Phase1`, `Phase2`, and so on therefore represent
different active workload combinations rather than warmup and measurement.
The phase header lists its active `{keyspace}/{task}` workloads. Each workload
then has one QPS/CPU line and one whole-task latency line containing average and
P50/P80/P95/P99. The phase ends with total CPU from `KeyspaceMetrics` and its
utilization relative to the configured worker capacity. Numeric values retain
up to three decimal places without insignificant trailing zeros. Drain and
cooldown are excluded. The HTML report renders the same phase summary in place
of the old measurement keyspace and task tables.

The example files produce separate `fairness-on.*` and `fairness-off.*` files
under `target/yatp-sim/`, so running one does not overwrite the other.

## Configuration

Pass a TOML file through `--config`. Durations use strings such as `100ms`,
`5s`, or `2m`. CPU costs, synchronous blocking times, jitter, and virtual-time
precharge use integer microseconds.

An absolute config path is used unchanged. For a relative path, the simulator
first checks the process working directory and then falls back to the
`yatp-sim` crate root. Consequently, `--config configs/fairness-on.toml` works
both from the repository root with `cargo run -p yatp-sim` and after changing
into `tools/yatp-sim`. Relative `report-path` and `summary-path` values still use
the process working directory.

Unknown fields are rejected. Invalid combinations such as open-loop without
`qps`, closed-loop with `qps`, zero concurrency, or an excessive fairness
precharge fail before the read pool starts.

### Complete example

This example keeps two keyspaces backlogged. The noisy keyspace has more
concurrent tasks, while both task classes use the same CPU cost and slice size.

```toml
duration = "60s"
warmup-duration = "5s"
stats-print-interval = "1s"
random-seed = 1
drain-on-stop = true
cooldown-duration = "5s"
report-path = "target/yatp-sim/report.html"
summary-path = "target/yatp-sim/summary.json"

[read-pool]
workers = 4
cpu-admission-mode = "fair-global"

[read-pool.keyspace-fairness]
enabled = true
use-wall-time = false
slice-precharge-us = 1000

[read-pool.global-cpu-admission]
dry-run = false
max-cpu-cores = 4.0
refill-interval = "100ms"
burst-window = "100ms"
admit-interval-us = 1000
request-timeout = "1h"

[[keyspace-groups]]
name = "noisy"
count = 1

[[keyspace-groups.tasks]]
name = "cpu-heavy"
arrival-mode = "closed-loop"
concurrency = 64
task-cpu-us = 100000
task-cpu-jitter-us = 0
slice-cpu-us = 1000
slice-cpu-jitter-us = 0
blocking-wall-us = 0
blocking-wall-jitter-us = 0
priority = "normal"
start-time = "0s"
duration = "60s"

[[keyspace-groups]]
name = "victim"
count = 1

[[keyspace-groups.tasks]]
name = "latency-sensitive"
arrival-mode = "closed-loop"
concurrency = 4
task-cpu-us = 100000
slice-cpu-us = 1000
```

Fields that are omitted from the second task use the defaults below.

### Simulator fields

| Field | Default | Description |
| --- | --- | --- |
| `duration` | `1m` | Total workload-generation time, including warmup. Drain time is not included. |
| `warmup-duration` | `0s` | Initial generation time reported separately and excluded from the measurement summary. Must be shorter than `duration`. |
| `stats-print-interval` | `1s` | Target interval for terminal summaries and report time-series windows. |
| `random-seed` | `1` | Seed for task, slice, and blocking-time jitter. It does not control YATP or OS scheduling. |
| `drain-on-stop` | `true` | Whether submitted tasks finish normally after generation stops. See [Stopping](#stopping). |
| `cooldown-duration` | `5s` | Idle delay after draining or cancellation completes and report data is frozen. The cooldown is excluded from all report metrics; `0s` disables it. |
| `report-path` | `target/yatp-sim/report.html` | Standalone HTML report path. Parent directories are created automatically. |
| `summary-path` | `target/yatp-sim/summary.json` | Machine-readable JSON report path. It must differ from `report-path`. |

### Read-pool fields

| Field | Default | Description |
| --- | --- | --- |
| `workers` | `4` | Fixed YATP worker count. The simulator does not use worker auto-scaling. |
| `cpu-admission-mode` | `disabled` | Admission implementation: `disabled`, `fair-global`, or `legacy-global`. Fair mode requires keyspace fairness; legacy mode requires the regular multilevel queue. |
| `keyspace-fairness.enabled` | `false` | Uses the keyspace-fair queue when true and the regular multilevel queue when false. |
| `keyspace-fairness.use-wall-time` | `true` | Charges time spent inside each `Future::poll()` when true; otherwise charges thread CPU time. |
| `keyspace-fairness.slice-precharge-us` | `0` | Virtual time charged at poll start and reconciled after the poll. Maximum: `1_000_000`. |
| `global-cpu-admission.max-cpu-cores` | `4.0` | Maximum aggregate task CPU. This determines refill rate; burst capacity is independently controlled by `burst-window`. |
| `global-cpu-admission.dry-run` | `false` | Charges and reports tokens without blocking fair dispatch or legacy initial admission. |
| `global-cpu-admission.refill-interval` | `100ms` | Token refill and retry cadence. Minimum: `1ms`; it must not exceed `burst-window`. |
| `global-cpu-admission.burst-window` | `100ms` | Maximum CPU time represented by a full bucket, independent of refill cadence. |
| `global-cpu-admission.admit-interval-us` | `1000` | Fair checkpoint interval or legacy runtime allocation granularity, depending on mode. |
| `global-cpu-admission.request-timeout` | `1h` | Absolute admission/runtime token deadline for a task. |

`use-wall-time` only includes synchronous time inside a poll. It does not include
time while a future is pending and not being polled.

In `fair-global` mode, the simulator constructs the real
`CpuThrottleManager`, `ReadLimiter`, and `FairGlobalCpuAdmissionController`.
Before the fair queue pops a task, the controller waits until the global bucket
has positive tokens. A popped task receives a permit unless its
`request-timeout` has expired. Inside every configured task slice, the
simulator burns at most `admit-interval-us` CPU and then calls the production
`fair_cpu_checkpoint()` function. `Continue` keeps running the current slice;
`YieldToScheduler` immediately yields to YATP. The next dispatch goes through
queue admission again. Consequently, admission can split one configured
`slice-cpu-us` into multiple YATP polls. A bypassed task has no permit, so its
checkpoints continue without throttling. Synchronous `blocking-wall-us` is not
charged to the global CPU bucket.

In `legacy-global` mode, the regular multilevel queue is retained. Each
simulated task uses production legacy initial allocation, waits on the failed
bucket's exact refill deadline, obtains runtime tokens through
`CpuTokenHandle::allocate_more_with_wait`, records actual CPU usage, and lets
the handle settle unused tokens on drop. This makes fair and legacy runs
directly comparable while keeping workload parameters identical.

The simulator creates unregistered Prometheus collectors and uses them to build
the real `KeyspaceMetrics` object. The same object is connected to the pool
builder for fair-queue metrics and to `ReadPool` for per-keyspace poll CPU and
wall time. Nothing is registered in the process-global Prometheus registry.

### Keyspace groups

A group creates one or more keyspaces with the same task configuration:

```toml
[[keyspace-groups]]
name = "oltp"
count = 10
```

| Field | Default | Description |
| --- | --- | --- |
| `name` | required | Unique group label used to identify the configuration. It is not the scheduling key. |
| `count` | `1` | Number of keyspaces created from the group. |

Every generated keyspace receives a distinct `u32` keyspace ID. All task
classes inside one expanded group instance share that keyspace ID. Fair
scheduling uses this ID; group and task names do not affect scheduling.

A group may have no task entries, which creates idle keyspaces for
idle-capacity experiments. The whole configuration must contain at least one
task class. The simulator currently implements equal-weight fairness and does
not accept a `weight` field.

### Task fields

Each task configuration is instantiated independently for every keyspace in
its group. `concurrency` is therefore per keyspace and per task class; it is not
shared by all keyspaces in a group.

| Field | Default | Description |
| --- | --- | --- |
| `name` | required | Task-class label, unique inside its group. |
| `arrival-mode` | required | `open-loop` or `closed-loop`. |
| `qps` | required for open-loop | Offered arrivals per second for each keyspace. It is rejected in closed-loop mode. |
| `concurrency` | required | Maximum outstanding tasks of this class for each keyspace. |
| `task-cpu-us` | required | Total thread CPU target for one task. |
| `task-cpu-jitter-us` | `0` | Maximum random deviation applied once to a task's total CPU target. |
| `slice-cpu-us` | required | Maximum thread CPU target for one poll. |
| `slice-cpu-jitter-us` | `0` | Maximum random deviation sampled independently for every poll. |
| `blocking-wall-us` | `0` | Synchronous non-CPU time spent inside every poll. |
| `blocking-wall-jitter-us` | `0` | Maximum random deviation sampled for each poll's blocking time. |
| `priority` | `normal` | `high`, `normal`, or `low`; it controls ordering inside the selected keyspace. |
| `start-time` | `0s` | Time after simulator start when this task class begins generating work. |
| `duration` | `0s` | Generation duration. Zero means until the global `duration` ends. |

The generation window is the half-open interval:

```text
[start-time, min(global duration, start-time + task duration))
```

Tasks already submitted at the end of this window continue running. The window
only controls new arrivals and closed-loop replacement tasks.

#### Open-loop arrivals

Open-loop mode produces arrivals at absolute deadlines derived from `qps`:

```text
deadline(n) = simulation start + start-time + n / qps
```

`n` begins at zero. For example, `qps = 2` in `[0s, 1s)` produces arrivals at
`0ms` and `500ms`; the boundary at `1s` is excluded.

If the task class already has `concurrency` outstanding tasks, that arrival is
suppressed. It is not delayed and submitted later. The report records every
arrival as `offered`, every accepted arrival as `submitted`, and the rest as
`suppressed`. Thus, for an open-loop runtime:

```text
offered = submitted + suppressed
```

If the controller reaches the generation boundary before it has processed all
earlier deadlines, those remaining arrivals are also recorded as suppressed
rather than silently dropped.

#### Closed-loop arrivals

Closed-loop mode fills the task class to `concurrency` at `start-time`. Every
completion immediately submits one replacement while its generation window is
still active. `qps` is not used and must not be configured.

For example, a group with `count = 10` and a closed-loop task with
`concurrency = 4` maintains up to four outstanding tasks for each keyspace, or
40 tasks in total.

#### Task slices

A task samples its total `task-cpu-us` once and runs in one or more polls. Each
poll samples `slice-cpu-us`, burns the smaller of that value and the remaining
logical CPU target, optionally blocks synchronously for `blocking-wall-us`, and
then calls `yield_to_scheduler()` if more CPU work remains.

CPU work is measured with thread CPU time. Synchronous blocking intentionally
occupies a YATP worker but consumes little thread CPU, which makes it useful for
comparing CPU-time and wall-time fairness accounting.

Fair scheduling can choose another keyspace only between polls. A large slice
cannot be preempted after it starts, so smaller slices normally produce smoother
short-window scheduling.

### Jitter and `random-seed`

The three jitter fields sample uniformly from an inclusive range:

```text
sampled = uniform(max(minimum, base - jitter), base + jitter)
```

The minimum is `1us` for task and slice CPU and `0us` for blocking wall time. A
jitter value of zero uses the base value exactly.

- `task-cpu-jitter-us` is sampled once when an offered task is submitted.
- `slice-cpu-jitter-us` is sampled independently for every poll.
- `blocking-wall-jitter-us` is sampled independently for every poll.

Samples are derived from `random-seed`, the task-runtime identity, its offered
sequence number, the slice index, and the sample kind. Worker execution order
does not affect them. Thus matching logical tasks receive the same costs in
fairness-on and fairness-off runs even though their actual dispatch order may
differ.

`random-seed` does not make an entire run deterministic. Worker races, CPU
frequency, host load, and OS scheduling remain real-time effects.

### Stopping

At the global `duration`, the simulator stops producing open-loop arrivals and
closed-loop replacements.

- `drain-on-stop = true` waits for every submitted task to finish all remaining
  slices before destroying the pool.
- `drain-on-stop = false` sets a shared cancellation flag. Submitted tasks exit
  at their next slice boundary, and the simulator waits for those cooperative
  exits before destroying the pool.

Cancellation cannot interrupt a CPU burn or synchronous sleep already running
inside a poll. Consequently, `false` shortens shutdown but is not an
instantaneous hard abort.

After draining or cooperative cancellation completes, the simulator freezes
the report data and keeps the read pool alive without submitting work for
`cooldown-duration`. It then shuts down the pool, writes the reports, and exits.
This idle cooldown defaults to `5s`, is excluded from periodic windows and all
summary phases, and can be disabled with `cooldown-duration = "0s"`.

## Metrics and reports

The collector and machine-readable JSON separate measurements into four phases:

- `warmup`: `[0, warmup-duration)`, omitted when `warmup-duration = "0s"`;
- `measurement`: `[warmup-duration, duration)`, used by the main report tables;
- `drain`: after generation stops until all submitted tasks finish or
  cooperatively cancel, omitted when no drain interval is observed; and
- `total`: the complete measured run, including warmup and drain but excluding
  the final cooldown.

Periodic `windows` use the same phase labels and target
`stats-print-interval`. These are real-time snapshots, so an interval boundary
can be slightly later than its target if the workload controller is busy.

### Metric sources

Internal scheduler metrics come from the production `KeyspaceMetrics` path.
The simulator only collects lifecycle data that `KeyspaceMetrics` does not
provide:

| Metric | Source | Scope | Fairness off |
| --- | --- | --- | --- |
| task-poll CPU time | `KeyspaceMetrics` | keyspace | available |
| task-poll CPU time by task runtime | read-pool poll observer | keyspace and task class | available |
| task-poll wall time | `KeyspaceMetrics` | keyspace | available |
| fair-queue length | `KeyspaceMetrics` | keyspace | unavailable |
| fair-queue task-slice waits | `KeyspaceMetrics` | keyspace | unavailable |
| fair-queue task-slice wait duration | `KeyspaceMetrics` | keyspace | unavailable |
| offered, submitted, suppressed, completed, cancelled | simulator controller | keyspace and task class | available |
| whole-task latency | simulator completion path | keyspace and task class | available |
| initial token retry count and wait | production legacy admission plus simulator timing | run | available |
| runtime token allocation count and wait | production `CpuTokenHandle` plus simulator timing | run | available |

The fair-queue metrics are serialized as `null` and displayed as `N/A` when
fairness is disabled. They are not reported as zero, because the regular
multilevel queue does not execute those observation paths.

The internal histogram meanings are specific:

- fair-queue length is the number of slices already queued for that keyspace
  immediately before a new slice is pushed;
- task-slice waits is the number of successful pops from the whole fair queue
  while that slice was waiting, not only pops from the same keyspace; and
- task-slice wait duration is the time from that slice entering the fair queue
  until it is popped.

Task-poll CPU and wall time cover time inside `Future::poll()` only. They do not
include time waiting in a queue. The whole-task latency starts immediately
before a successful `ReadPoolHandle::spawn()` and ends when the task future
exits, so it includes initial queueing, later requeueing, CPU work, synchronous
blocking, and yield cycles. Cooperatively cancelled tasks increment
`cancelled` but are excluded from the completed-task latency histogram.

`KeyspaceMetrics` has no task-class label. If several task classes share a
keyspace, their internal CPU, wall, and fair-queue metrics are intentionally
aggregated at keyspace scope; task lifecycle counts and whole-task latency stay
separate. To support task-level comparison, the simulator also mirrors poll CPU
time through the existing read-pool poll observer into a task-runtime counter.
This supplements the missing task label; it does not replace the authoritative
keyspace CPU metric or invent task-level wall/fair-queue values. The report uses
the expanded configuration for the keyspace list. It does not expose the
fair-queue group-count gauge because that gauge depends on the production
maintenance runner, which this standalone tool does not start.

Histogram percentiles are bucket upper-bound approximations, not exact sample
percentiles. JSON distributions include the raw cumulative buckets and an
`overflow_count` so another tool can reinterpret them. If a percentile rank
falls above the largest finite bucket, that percentile is `null`/`N/A` instead
of being understated. Whole-task latency uses 25 ms buckets between 250 ms and
500 ms to retain useful resolution for legacy-queue tail latency. A task that
spans a window boundary is counted in the window where its completion is
observed; therefore a window can have more
completions than submissions because of tasks carried in from the previous
window. Snapshots are not a stop-the-world operation: workers continue updating
`KeyspaceMetrics` while the controller reads keyspaces one by one. The final
poll metrics are recorded before its completion notification, so under a
completion backlog internal CPU/wall data may appear one window earlier than
the corresponding lifecycle completion, but not later.

### Report files

Both output files contain the same `ReportData` model:

- `config`: the effective configuration, including defaults;
- `keyspaces` and `task_runtimes`: the expanded workload identities;
- `windows`: periodic warmup, measurement, and drain samples; and
- `summary`: aggregate `warmup`, `measurement`, optional `drain`, and `total`
  windows, plus numbered `workload_phases` split at task start and end
  boundaries.

The top-level `schema_version` is `1`. Prefer the JSON file for scripts, AI
analysis, and comparisons between fairness-on and fairness-off runs. The HTML
file is standalone and focuses on warmup and measurement; it does not render
the drain summary or drain interval points. The embedded JSON keeps drain data
so scripts can still account for tasks that finish after generation stops. The
HTML includes the workload-phase summary and these full-width time-series
charts, in order:

1. `Task latency avg by task runtime`;
2. `Task latency p99 by task runtime`;
3. `Task-slice wait p99 by keyspace`;
4. `Task QPS by task runtime`;
5. `Task CPU consume by keyspace`, including a `total` series;
6. `Keyspace Fair Queue Length`; and
7. `Keyspace Fair Queue Task Slice Waits`.

Task latency and QPS use `{keyspace}-{task}` series. CPU and fair-queue charts
use the keyspace dimension provided by `KeyspaceMetrics`. The final two charts
show one p99 line per keyspace from their respective histograms. The production
Task Slice Waits Grafana panel aggregates selected keyspaces into a heatmap;
this report intentionally uses p99 lines instead to preserve the requested
keyspace dimension. Histogram p99 values remain `N/A` when they fall above the
largest finite bucket.

Time-valued axes, tick labels, and tooltips automatically select `us`, `ms`, or
`s` from the displayed range. Axis ticks keep only useful significant digits,
while tooltips retain more precision for exact inspection. Hovering over a
chart shows the current values for its visible series. Clicking a legend label
focuses the chart on that series; clicking the only visible label again restores
all series. The configuration and interval-detail table are collapsed by
default. The report does not load a CDN or other network resource. Its markup,
CSS, and JavaScript are maintained separately in
[`templates/report.html`](templates/report.html); Rust only serializes and
safely embeds the report data.

## How the simulator works

The simulator uses the real CSE read-pool and YATP queue paths. It does not
implement its own scheduler.

```mermaid
flowchart LR
    G["Open/closed-loop generator"] --> S["ReadPoolHandle::spawn"]
    S --> Q{"Fairness enabled?"}
    Q -->|yes| F["Keyspace-fair queue"]
    Q -->|no| M["Regular multilevel queue"]
    F --> P["Worker polls one task slice"]
    M --> P
    P --> D{"Task complete or cancelled?"}
    D -->|yes| C["Notify workload controller"]
    D -->|no| Y["yield_to_scheduler"]
    Y --> Q
```

With fairness enabled, `YatpKeyspaceFairQueue` groups tasks by keyspace. The
outer queue selects a non-empty keyspace by virtual time; that keyspace's
multilevel inner queue selects a task.

`ReadPoolHandle` wraps every task. In fair mode, that wrapper accounts each
`Future::poll()` using thread CPU or wall time. Optional precharge is applied
and reconciled by the same production path:

```text
poll start:  virtual_time += slice_precharge_us
poll finish: virtual_time += measured_us - slice_precharge_us
```

When measured time is below the precharge, the production downward-correction
path is used. With fairness disabled, the same generated futures run through
the regular multilevel queue, so queue selection is the intended difference.

The workload controller uses one runtime for each `(keyspace, task class)`.
It owns arrival deadlines, outstanding counts, and offered sequence numbers.
The same controller records task lifecycle counts and whole-task latency. A
completion notification is delivered only after the production wrapper has
recorded that task's final poll into `KeyspaceMetrics`. At a capture deadline,
the controller reads the cumulative metrics immediately rather than delaying
the snapshot to empty a busy completion queue. Sampling continues during
drain, and the final summary is captured before the read pool is shut down.
Terminal interval output is emitted once per keyspace and task class rather
than as one run-wide aggregate.

## Usage notes

- This is a real-time workload runner, not a deterministic discrete-event
  simulator.
- Keyspace fairness is equal-weight and work-conserving; it is not a CPU hard
  cap.
- Scheduling is cooperative, and a running poll cannot be preempted by queue
  fairness.
- Priority affects ordering within a selected keyspace. It does not bypass
  cross-keyspace virtual-time ordering in fair mode.
- `fair-global` and `legacy-global` use the production resource-control
  admission paths; `disabled` is the only mode without token admission.

## Relevant implementation

Before changing scheduling behavior, check:

- [`src/read_pool.rs`](../../src/read_pool.rs), which wraps read-pool tasks and
  accounts each poll;
- [`components/tikv_util/src/yatp_pool/mod.rs`](../../components/tikv_util/src/yatp_pool/mod.rs),
  which constructs YATP pools and implements the keyspace-fair queue;
- [`components/tikv_util/src/fairness.rs`](../../components/tikv_util/src/fairness.rs),
  which provides shared virtual-time primitives; and
- [`components/tikv_util/benches/yatp_fair_pool/mod.rs`](../../components/tikv_util/benches/yatp_fair_pool/mod.rs),
  which is the existing real-YATP benchmark and pool-construction reference.

The resource-control simulation introduced by
[`e8d3100ffd6f8fb59934db456c3479da5bd3ee4a`](https://github.com/tidbcloud/cloud-storage-engine/commit/e8d3100ffd6f8fb59934db456c3479da5bd3ee4a)
is a useful workload-configuration reference, but its token admission and retry
loop do not model YATP queue fairness.
