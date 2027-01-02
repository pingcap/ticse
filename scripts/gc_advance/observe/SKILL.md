---
name: gc-advance-observe
description: Laptop-side companion for the staged GC safe point advance on prod-cassandra-chat-on-TiKV. For one step's time window it answers the two questions the pod-side tooling cannot - how many major compactions the step actually triggered (count, gate, input size, worker duration, per-store change-set rate, from TiKV logs) and whether the customer felt it (TiDB P99/P999/P9999 and slow-query count against a same-clock baseline, from Clinic) - then gives an OK / REDUCE / STOP verdict with an exit code. Use after pushing a step, when deciding whether to keep the step size, or to reconcile the plan's predicted release count against reality.
---

# gc-advance-observe
The pod-side half of this operation is the `gc-safepoint-staged-advance` skill: it runs inside
a TiKV or PD pod, pushes the safe point one step at a time with `pd-gc-barrier`, and watches
per-store download rates off each store's `/metrics`. A pod has no log file (stdout only) and
no route to Clinic, so two things stay invisible there:
- how many majors a step actually fired, how big they were, how long the worker took, and how
  fast the change sets landed on each store
- what it did to the customer: query latency and slow-query count

This skill covers exactly those two, from hwy's Mac, through the `clinic` CLI. Run it after a
step lands and it tells you whether to keep the step size, halve it, or stop.

## Files
- `observe-step.py`: the whole thing, python3 stdlib only. Subcommands `report` and `steps`.

## Cluster facts
These are the documented defaults; the flags exist only for when a second cluster needs the same treatment.
| thing | value | used for |
|---|---|---|
| logical cluster id | `10658480506726873193` | TiDB metrics, Loki, slow query, and the GC safe point gauge |
| resource pool id | `2053779186438373376` | TiKV / tikv-worker metrics, reached by adding `--pool` |
| Clinic org id | `1372813089197079813` | portal and Grafana links |
| Loki namespace | `tidb2053779186438373376` | injected by the CLI, do not pass it yourself |
| TiKV pods | `db-9df550f1-tikv-<6 chars>` | the instance regex; workers are `*-tikv-worker-*` and are excluded |
| TiKV build | `2fe4088e9a` (release-nextgen-20251011) | the build the log strings below were read from |
| portal | https://clinic.pingcap.com/portal/#/orgs/1372813089197079813/clusters/10658480506726873193 | |

`--pool` resolves the parent through the **logical** cluster id. Passing the pool id to
`--cluster-id` fails with `--pool is only supported for premium clusters with parent_id`.

## Picking the window
Three ways, in order of preference.
```bash
cd /Users/hwy/dev/cloud-storage-engine/.claude/skills/gc-advance-observe

# From the pod journal: copy $WORKDIR/journal.log off the pod first.
python3 observe-step.py steps --journal journal.log
python3 observe-step.py report --journal journal.log --step 7

# Just watch the last N minutes.
python3 observe-step.py report --window-min 10

# An explicit window, epoch seconds or RFC3339, for a step that landed a while ago.
python3 observe-step.py report --start 2026-09-15T03:10:00Z --end 2026-09-15T03:25:00Z
```
With `--journal` the window runs from the step's `SET` line to its `LANDED` line plus
`--window-min`, cut short by the next step's `SET` so two steps never share a window. The
journal's `plan releases N regions` also becomes `--predicted`, which is what makes the
actual-vs-predicted ratio possible. That ratio is the single most useful number here: it says
whether the gate recompute in `gc-plan.py` is right, and it is the only thing that lets the
step size grow.

Other flags: `--baseline-days` (default 3, `0` skips the baseline and roughly halves the
runtime), `--budget-mib-s` (100), `--slow-threshold-s` (1.5), `--p999-stop-s` (1.5),
`--timeline` (default `gc-advance-timeline.md` in the working directory), `--verbose` to watch
the Clinic calls go by.

Each run prints the report, appends one row plus its reasons to the timeline file, and exits
`0` OK, `1` REDUCE, `2` STOP, so it chains: `python3 observe-step.py report ... || halve_step`.

## What the report says
**Majors.** `trigger major compaction for tombstones|old-version data` is the authoritative
count, one line per major on the leader. Split by gate and by leader store. The shard tags from
those lines then drive everything else: input sizes come from the matching `start major compact`
lines, worker durations from `got response from remote compactor` filtered by those tags, and
the per-store change-set arrival rate from `shard meta apply change set ... major_compaction {`
counted per (instance, second). That last number is the real λ the collision budget in the plan
doc is about: 3 or more on one store in one second is a REDUCE.

**Customer impact.** TiDB P99 / P999 / P9999 and the count of slow queries over 1.5 s, each
against the same clock window on the prior `--baseline-days` days. The baseline has to be
same-hour-of-day: this workload is diurnal, so an adjacent quiet hour reads as an improvement
no matter what the step did. Per-day numbers stay in the report so one odd day is visible
instead of being averaged away.

**Red lines.** Local fallback, worker busy, and per-store S3 download against the budget.

## Verdict
| verdict | condition | why |
|---|---|---|
| STOP | TiDB P999 over `--p999-stop-s` | the agreed customer line from the plan doc |
| STOP | majors over 2x `--predicted` | the gate recompute is wrong. Shrinking the step does not fix a wrong model |
| REDUCE | any `remote compactor is busy` line | the worker rejected work and TiKV is backing off. Baseline is 0. One notch below local fallback because the compaction is retried, not moved onto TiKV |
| REDUCE | per-store S3 get over `--budget-mib-s` | the 100 MiB/s per-node compaction download budget. The reason line carries the baseline peak, because idle traffic on this cluster already sits at 30-90 MiB/s |
| REDUCE | 3+ major change sets on one store in one second | the collision constraint: a store's disk must not be saturated for more than a second at a time |
| REDUCE | slow queries over twice the baseline, plus two | the plus two keeps a quiet baseline of zero from halving the step over a single slow query |
| REDUCE | no TiKV log line at all in the window | every zero in the report is then unknown rather than confirmed |
The other budget numbers from the plan doc, for reading the panels by hand: disk sustained
596 MiB/s, NIC sustained 894 MiB/s, and a store must stay under 100 MiB/s over any 15 second
window.

## Absent is often the right answer
Four of the log queries have a baseline of zero lines, so "nothing came back" is usually the
result, not a failure. To keep that honest the script runs one control query,
`{component="tikv"}` with limit 1 over the same window, whenever the zero-baseline needles all
came back empty. If the control returns a line, the log path is alive and the zeros are real -
the report says "confirmed by a live control query". If the control is empty too, the report
says the zeros are unknown and the verdict drops to REDUCE. Any Clinic call that fails outright
is listed at the bottom of the report with its error, never silently counted as zero.

## Log lines
All strings are verbatim. Every TiKV line looks like
`[2026/09/14 08:36:43.652 +00:00] [INFO] [file.rs:NNN] ["<store>:<region>:<epoch> message"] [k=v]...`
and the Loki stream label `instance` is the pod name.
| line | meaning | verified |
|---|---|---|
| `trigger major compaction for tombstones` / `... for old-version data` | the gate, leader side, one per major. Carries `gc_safe_point` `max_ts` `ratio` `data_size` `old_data_size` | staging testbed, same build |
| `start major compact, num_ids: N, input_size: B` | the request sent to the worker | staging testbed, same build |
| `got response from remote compactor` with `[takes=..] [status=200]` | worker finished. Logged for **every** compaction, so it is filtered by the majors' shard tags. `takes` comes back as both `4.26s` and `450ms` | prod, 2026-09-14 |
| `shard meta apply change set ... major_compaction {` | one per replica; counting per instance per second gives the arrival rate | prod, 2026-09-14 (the `major_compaction {` variant returns 0, the `flush {` variant returns lines) |
| `start compaction for ` | compaction ran locally on TiKV. Expected after the cop-worker scale-out, reported not fatal. [`components/kvengine/src/compaction.rs`](https://github.com/tidbcloud/cloud-storage-engine/blob/cloud-engine/components/kvengine/src/compaction.rs) | prod, 2026-09-14, 0 lines |
| `remote compactor is busy` | worker rejected, TiKV backs off | prod, 2026-09-14, 0 lines |

## Clinic rules
Clinic is shared production infrastructure. **Every call is serial with a 2 second pause**, and
that is built into the script, not left to the caller - a previous session took the platform
down with 16 concurrent agents. Do not run two copies of this script at once, and do not wrap
it in anything that fans out.
Auth is already configured (`~/.config/clinic/config.json`, env `prod`). The script strips the
proxy variables from the environment it passes to `clinic`; if you call `clinic` by hand first
`unset HTTP_PROXY HTTPS_PROXY ALL_PROXY http_proxy https_proxy all_proxy`. The authority on the
CLI is `.ai/doc/clinic-cli-reference.md`.
A full run with the default 3 baseline days is 29 calls and takes about 2 minutes; steps cannot
land faster than every 10 minutes anyway, so it fits between them.

## Query shapes and their traps
- TiKV metrics: `--cluster-id <logical id> ... --pool`, with `--pool` **last**. TiDB metrics and
  the safe point gauge take no `--pool`.
- `tikv_raftstore_keyspace_gc_safe_points{keyspace_name="10658480506726873193"}` is aggregated
  with `min by (keyspace_name)`, never `max`: a store that has not refreshed yet would otherwise
  hide the laggard. Under `--pool` only the SYSTEM keyspace exists, which is why it is queried
  without it.
- `metrics range` opens a browser unless you pass `-o json`.
- Slow queries: `clinic_data_proxy.slow_query_logs` is partitioned on a **`YYYYMMDD` string**
  `date` column, and the query is rejected without a filter on it. `time` is a **double of epoch
  seconds**, not a timestamp - comparing it to `'2026-09-14 11:01:22'` fails with
  `Cannot apply operator: double <= varchar`. A window spanning UTC midnight needs both days in
  the `IN` list.
- Loki caps a query at 1000 lines and a 7 day window. A capped window is halved and rescanned,
  up to 4 levels; still capped and the report marks the count a lower bound. The two halves do
  not double-count: `--end` is exclusive, measured on this cluster by splitting a 40 s window of
  `got response from remote compactor` at a second that carried two lines - both landed in the
  right half only, and the halves had no line in common. Server-side aggregation caps at 500
  series, so no `count by (...)`.
- `got response from remote compactor` is high volume on its own, so instead of splitting the
  window it is narrowed server-side to the majors' shard tags:
  `{component="tikv"} |~ "(tag1|tag2|...) got response"`, 50 tags per query.
- Disk write latency goes through `--data-server`, which returns **0 series on this cluster**.
  The report says so and points at the Grafana link; do not read the empty result as a healthy
  disk.

## What this cannot see
- **When a major finished.** There is no completion log and no metric. `got response from remote
  compactor` is the worker's answer, not the moment the new files are live on all three replicas.
- **How many majors are queued.** `kv_engine_compaction_trigger_counter` has no major label, so
  the Loki line count is the only source. If Loki drops lines, the count is low and nothing says so.
- **Disk saturation on this cluster**, per the `--data-server` gap above. The one-second
  saturation constraint has to be read off the Grafana panel by a person.
- **Anything between steps.** The window is bounded by the journal, so a major that fires late,
  after the next step's `SET`, is attributed to the next step.
- **Whether a latency move is the advance.** The baseline makes a same-clock comparison, it does
  not isolate cause. A deploy, a hot key, or a customer traffic change lands in the same numbers.
