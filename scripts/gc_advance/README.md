
# gc-safepoint-staged-advance

Tooling behind Plan A of "UE GC safe point 推进方案：TiKV 侧评估"
(`https://pingcap.feishu.cn/docx/TPpfdKsRloxdMmx065Xc9Rbrnfg`). The push uses the
`pd-gc-barrier` tool from the TCOC-5952 runbook
(`https://pingcap.feishu.cn/wiki/Mx4rwuJnfijExYko6uvcPrE9nkd`, tikv/pd PR #11223).
Nothing here restarts or reconfigures TiKV, and nothing deletes a barrier.

## Files
- `gc-advance.sh`: everything that touches PD, stores, certs, the tool. Subcommands `check plan step advance-minutes loop safepoint-status ledger sched`.
- `gc-plan.py`: offline planning math, stdlib only.
- `tests/`: unit tests, end-to-end tests, and the stub PD / TiKV / pd-gc-barrier they run against.
- `make-fake-stats.py`: synthetic input for a self-test without a cluster.
- The `pd-gc-barrier` binary is not a script: build it from PR #11223 for the pod's arch (`uname -m`; m8g / the staging pods are `aarch64`) and copy it in (`kubectl cp` from the jump pod, or the S3 copy in the runbook).

## Where to run it
A TiKV pod or a PD pod, both verified on the testbed. The script is a plain HTTPS client:
it calls PD's `/pd/api/...` and each TiKV's status port `20180`. The pod only decides which
client cert it presents, so set `CERT_DIR` to `/var/lib/tikv-tls` on a TiKV pod or
`/var/lib/pd-tls` on a PD pod (a PD cert is accepted by the TiKV status server). A PD pod is
the easier host: one container, so `kubectl exec` needs no `-c`, and the per-store collection
does not spend TiKV's CPU. Any of the three PD pods will do, since `PD_ENDPOINTS` is the
service DNS name, not a local address.

## On the customer cluster
Paste the three scripts (gc-advance.sh, gc-plan.py, collect-shards.py) into the pod, write `gc-advance.env` next to them, then:
```bash
cd /tmp/gc
cat > gc-advance.env <<'EOF'
PD_ENDPOINTS=https://db-9df550f1-pd.tidb2053779186438373376.svc.cluster.local:2379
KEYSPACE_NAME=10658480506726873193
RECOVERY_BARRIER=<the recovery barrier id from the runbook>
CERT_DIR=/var/lib/pd-tls
TOOL=/tmp/pd-gc-barrier
WORKDIR=/tmp/gc-advance
EOF
bash gc-advance.sh check            # deps, certs, PD, keyspace GC type, tool arch, store count
bash gc-advance.sh sched set 64     # hold PD's region balancing down for the duration
bash gc-advance.sh plan             # collect every store, then read the ASCII overview
bash gc-advance.sh loop --steps 1 --dry-run
bash gc-advance.sh loop --steps 40
bash gc-advance.sh sched restore
```
`check` must print `CHECK PASSED` before anything else. It refuses a keyspace whose
`gc_management_type` is not `keyspace_level`, and it reads the four gate thresholds from a
store's `GET /config` so `plan` does not guess them.

The recovery barrier is created and deleted by hand, per the TCOC-5952 runbook. This script
never creates or deletes one; if it is missing, `loop` stops and says so.

## What each subcommand does
- `plan`: collects every Up store (`GET /pd/api/v1/stores`, no tiflash; then per-shard `GET /kvengine/<id>` on each store, serial) into `$WORKDIR/stats-<utc>/` and runs `gc-plan.py` on it. A store failure or Ctrl-C discards the round and plan refuses to cut steps from partial data. `plan --dry-run-100-regions` times 100 shards on one store and extrapolates the cost; `plan --dry-run-one-store` collects one whole store for its real cost; neither writes anything. Per shard, from `cfs[0].levels[level>=2]`
  (WRITE_CF): `lv2plus_max_ts` (max), the tombstone gate exactly, the old-data gate
  estimated from entry counts because the byte counter is not exported per level. Writes
  `steps.csv`, `candidates.csv`, `issues.md`, `summary.json` and an ASCII overview, and
  prints the overview: candidate density by age, the first and last steps, which limit is
  setting the pace, and the total cost in `tidb_gc_run_interval` units. There is no browser
  in a pod. A same-`max_ts` group larger than the step size is the plan doc's hard boundary:
  exit 3.
- `safepoint-status`: `pd-gc-barrier show`, every timestamp also annotated in UTC+8.
- `loop --steps N [--dry-run]`: N times: wait for any pending barrier to land, re-read the
  env file, `plan`, push step 1 of that fresh plan, wait for it to
  land, widen the hours cap, then watch for `OBSERVE_SECONDS`. Rows 2+ of a plan are never
  executed: `lv2plus_max_ts` drifts (3.8 shards/min on the testbed, about 6/min on
  prod-cassandra), so a row cut from an older collection would be wrong by the time it ran.
  Before each step the journal prints the backlog, the drift, a reconcile of the previous
  step, and what the next step would release. Stops with `LOOP HANDOVER` when the backlog
  fits inside one step. Ctrl-C stops before the next `set`.
- `watch --seconds 15`: two `/metrics` samples from every store, per-store
  `kv_engine_dfs_throughput_bytes{type="get"}` and `kv_engine_level_write_bytes` in MiB/s,
  flagged over `DOWNLOAD_BUDGET_MIB`. Stores are scraped one after another, so each rate
  uses that store's own elapsed time.
- `ledger [--majors N]`: the audit table `$WORKDIR/steps.tsv`, one row per barrier write: seq, issued time, mode, plan dir, previous barrier, target TSO and UTC+8 time, predicted released/possible, set_ok, landed time and seconds, settled time, stores confirmed, outcome, majors_observed. `--majors N` fills the last column of the newest row from the worker-log count. Journal lines quote the row as `#seq`.
- `sched show|set <N>|restore`: PD's `region-schedule-limit`. `set` saves the cluster's own
  value once, `restore` puts that value back rather than assuming one.

Everything goes to `$WORKDIR/journal.log`.

## Three limits per step
A step's target TSO is the smallest of three bounds, so the tightest one decides.
`steps.csv` carries `released_regions`, `possible_regions` and `limited_by` for every row,
and `loop` logs them before the set.

| limit | knob | what it bounds |
|---|---|---|
| regions | `REGIONS_PER_STEP` (10, capped by `MAX_REGIONS_PER_STEP`) | what the gate recompute predicts this step releases |
| max-possible | `MAX_POSSIBLE_REGIONS_PER_STEP` (30) | what could fire if the old-data estimate is wrong: shards passing the tombstone gate, plus those within half a threshold of the old-data gate |
| hours | `FIRST_STEP_HOURS` (0.5), ramped 1.5x per landed step up to `MAX_STEP_HOURS` (8) | how far one step moves the safe point, the only bound that does not depend on our own recompute |

Why the last two exist: the engine compares old-data **bytes**, the status endpoint exports
only entry **counts**, so that gate can only be estimated. On the testbed's first step the
recompute predicted 10 regions while 309 shards sat close enough to the threshold to
possibly fire, and 889 matured in the window at all. Cutting by the prediction alone leaves
no second line of defence. The hours cap also makes the first step of a loop a de-facto
probe: at 0.5 h it usually releases nothing while proving the whole barrier path works.

After each step `loop` reconciles: of the shards the previous step was expected to release,
how many stopped being candidates. A ratio near 1 means the model is right.

Both step knobs can be changed while `loop` is going, effective on the next step:
```bash
echo 20 > $WORKDIR/REGIONS_PER_STEP
echo 24 > $WORKDIR/MAX_STEP_HOURS
```
Everything else lives in `gc-advance.env`, which overrides the process environment; the
mechanics (`RAMP`, `POLL_SEC`, `LAND_TIMEOUT_SEC`, the gate margin, the observation floor)
are fixed in the script because they are not decisions.

## Cadence: one landing per `tidb_gc_run_interval`
The barrier only caps the safe point. TiDB's GC worker advances the txn and GC safe points
when it starts a GC job, and it starts one at most every `tidb_gc_run_interval`, whose floor
is 10 minutes. Five landings measured on the testbed took 60, 226, 105, 121 and 527 seconds,
depending on how far into the interval the set landed. So the way to shorten the operation
is a bigger step, not a faster one. If `tidb_gc_life_time` is larger than the lag being
closed, the safe point stops at `now - tidb_gc_life_time` instead of the target and the step
times out: check both variables before starting.

## Tests
```bash
python3 -m unittest tests/test_gc-plan.py -v   # 17 cases
bash tests/test_gc-advance.sh                  # 39 assertions
python3 make-fake-stats.py /tmp/fake 300 && python3 gc-plan.py --stats-dir /tmp/fake
```
The last one exits 3 on purpose: the synthetic data holds a 15-shard tie group.

## Known limits
- The old-data gate is an estimate. The first steps compare the reconcile ratio and the
  major count from the logs against the prediction to calibrate.
- Collection is a snapshot, and `/kvengine/keyspace/<id>` walks every SST file: about 60k to
  100k file objects per store on the customer cluster, on a two-thread status server shared
  with `/metrics`. Keep it serial, keep the pause between stores.
- `$WORKDIR` only grows: about 212 MB per collection on 15 stores. Delete old `stats-*`
  directories by hand if space gets tight; the `plan/` output is tens of KB.
- `watch` sees download rates, not TiDB latency or slow queries. Those stay on the Clinic
  panels, or the `gc-advance-observe` skill.
