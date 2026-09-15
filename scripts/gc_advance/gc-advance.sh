#!/usr/bin/env bash
# Staged GC safe point advance, run from inside a PD pod (a TiKV pod works too;
# point CERT_DIR at that pod's certs).
# Needs only bash, curl, awk, python3 (for `plan`), the pod's mTLS certs, and the
# pd-gc-barrier binary (tikv/pd PR #11223) copied into the pod.
#
#   gc-advance.sh check                       prerequisites, PD, keyspace, tool
#   gc-advance.sh plan                        collect per-shard stats from every store,
#                                             then cut steps (python3 gc-plan.py)
#   gc-advance.sh plan --dry-run-100-regions  time 100 regions on one store and
#                                             extrapolate the cost; writes nothing
#   gc-advance.sh plan --dry-run-one-store    collect one whole store for its real
#                                             cost; writes nothing
#   gc-advance.sh step [--plan FILE]          push row 1 of the last plan, then wait
#   gc-advance.sh loop [--steps N] [--dry-run] N times (default 1): plan, then step
#   gc-advance.sh advance-minutes N           no plan: move the barrier N minutes past
#                                             where it is, then wait like step
#   gc-advance.sh loop --advance-minutes M [--repeat K]
#                                             repeat that K times (default 1)
#   gc-advance.sh safepoint-status            barrier + safe point, times also in UTC+8
#   gc-advance.sh ledger [--majors N]         the audit table, one row per barrier write;
#                                             --majors N records the worker-log count
#                                             on the newest row
#   gc-advance.sh sched show|set <N>|restore  PD region-schedule-limit around the advance
#
# `loop` re-plans before every step and always pushes step 1 of that fresh plan. Rows 2+
# of a plan are there to show the shape of the operation; they are never executed,
# because lv2plus_max_ts drifts and they would be cut from stale data.
#
# `step` pushes that same first row on its own, for when the target has to be read and
# approved before it is written: `plan`, read the overview, `step`. Same guards as `loop`.
#
# Settings live in ./gc-advance.env (or $GC_ADVANCE_ENV). The file wins over the process
# environment, so a bound cannot be widened from the command line: to change one you edit
# the file, and the file is the record.
#
#   PD_ENDPOINTS=https://db-<hash>-pd.<ns>.svc.cluster.local:2379
#   KEYSPACE_NAME=10658480506726873193   # logical cluster id
#   RECOVERY_BARRIER=<barrier id from the runbook>
#   CERT_DIR=/var/lib/pd-tls             # /var/lib/tikv-tls on a TiKV pod
#   TOOL=/tmp/pd-gc-barrier
#   WORKDIR=/tmp/gc-advance
#   REGIONS_PER_STEP=10                  # predicted regions released per step
#   MAX_REGIONS_PER_STEP=50              # hard cap on the above, incl. the hot-change file
#   MAX_POSSIBLE_REGIONS_PER_STEP=30     # cap on what could fire if the old-data estimate is wrong
#   FIRST_STEP_HOURS=0.5                 # how far the first step moves the safe point
#   MAX_STEP_HOURS=4                     # ceiling the per-step hours cap ramps up to
#   SETTLE_EXTRA_SEC=60                  # after every store holds the new safe point,
#                                        # wait this long so majors show in worker logs
#   SCHED_LIMIT=32                       # region-schedule-limit to hold during the advance
#   COLLECT_PAUSE_SEC=5                  # gap between stores while collecting
#   COLLECT_BATCH=10                     # shards fetched back to back
#   COLLECT_SLEEP_MS=5                   # pause between batches
#   LAND_TIMEOUT_SEC=780                 # give up waiting for a landing; one
#                                        # tidb_gc_run_interval plus slack
#   END_LAG_MIN=10                       # never move the safe point past now minus this
#   RAMP=1.5                             # multiply the hours cap after each landed step
#   OLD_DATA_POSSIBLE_FRACTION=0.5       # fraction of the old-data thresholds still
#                                        # counted as possible
#   POLL_SEC=15                          # polling spacing while waiting for a landing
#
# The env file is re-read before every step, so editing it changes the run in flight.
# Stop at any time with Ctrl-C; it takes effect before the next set. The script never deletes a barrier.
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CERT_DIR=/var/lib/pd-tls
TOOL=/tmp/pd-gc-barrier
WORKDIR=/tmp/gc-advance
REGIONS_PER_STEP=10
MAX_REGIONS_PER_STEP=50
MAX_POSSIBLE_REGIONS_PER_STEP=30
FIRST_STEP_HOURS=0.5
MAX_STEP_HOURS=4
SETTLE_EXTRA_SEC=60       # after all stores hold the safe point, so majors show in logs by return
STORE_POLL_SEC=30         # fixed: one /metrics scrape per store at most every 30 s
STORE_SETTLE_TIMEOUT_SEC=300  # fixed: a store not holding the safe point by then is a fault
SCHED_LIMIT=32
COLLECT_PAUSE_SEC=5       # gap between stores
COLLECT_BATCH=10          # shards fetched back to back before pausing
COLLECT_SLEEP_MS=5        # pause between batches, so a scrape can get in
RAMP=1.5                  # multiply the hours cap after each landed step
OLD_DATA_POSSIBLE_FRACTION=0.5  # old-data estimate at this fraction of the gate counts as possible
POLL_SEC=15               # show() polling while waiting for a landing
LAND_TIMEOUT_SEC=780      # tidb_gc_run_interval 10m + 3 min slack
END_LAG_MIN=10            # never move the safe point past now minus this

ENV_FILE="${GC_ADVANCE_ENV:-$HERE/gc-advance.env}"
[ -f "$ENV_FILE" ] && source "$ENV_FILE"
: "${PD_ENDPOINTS:?set PD_ENDPOINTS in $ENV_FILE}"
: "${KEYSPACE_NAME:?set KEYSPACE_NAME in $ENV_FILE}"

mkdir -p "$WORKDIR"
JOURNAL="$WORKDIR/journal.log"

CURL=(curl -sS --fail --max-time 300)
if [ "$CERT_DIR" != "none" ]; then
  CURL+=(--cacert "$CERT_DIR/ca.crt" --cert "$CERT_DIR/tls.crt" --key "$CERT_DIR/tls.key")
fi
[ "${INSECURE:-0}" = 1 ] && CURL+=(-k)
SCHEME="https"; [ "$CERT_DIR" = "none" ] && SCHEME="http"

log() { echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] $*" | tee -a "$JOURNAL" >&2; }
die() { log "ABORT $*"; exit 1; }

check_regions_per_step() {
  echo "$1" | grep -Eq '^[1-9][0-9]*$' || die "regions per step '$1' is not a positive integer"
  [ "$1" -le "$MAX_REGIONS_PER_STEP" ] || die "regions per step $1 exceeds MAX_REGIONS_PER_STEP=$MAX_REGIONS_PER_STEP (raise it in $ENV_FILE)"
}
tool() {
  local args=(--pd "$PD_ENDPOINTS" --keyspace-id "$KEYSPACE_ID" --timeout 30s)
  [ "$CERT_DIR" != "none" ] && args+=(--cacert "$CERT_DIR/ca.crt" --cert "$CERT_DIR/tls.crt" --key "$CERT_DIR/tls.key")
  "$TOOL" "${args[@]}" "$@"
}
tso_utc8() {
  # GNU date in the pod; BSD date on a laptop running the tests.
  local sec=$(( ( $1 >> 18 ) / 1000 + 8 * 3600 ))
  date -u -d "@$sec" '+%Y-%m-%d %H:%M:%S (UTC+8)' 2>/dev/null || date -u -r "$sec" '+%Y-%m-%d %H:%M:%S (UTC+8)'
}
LEDGER_HEADER="seq\tissued_utc8\tmode\tplan_dir\tprev_barrier_tso\ttarget_tso\ttarget_utc8\tpredicted_released\tpredicted_possible\tset_ok\tlanded_utc8\tland_secs\tsettled_utc8\tstores_confirmed\toutcome\tmajors_observed"
ledger_open() {
  # One row per push, appended by push_barrier and completed by settle. seq is the row
  # number, so it stays unique across invocations; the journal quotes it as #seq.
  LEDGER="$WORKDIR/steps.tsv"
  [ -s "$LEDGER" ] || printf '%b\n' "$LEDGER_HEADER" > "$LEDGER"
  LEDGER_SEQ=$(( $(wc -l < "$LEDGER") ))
}
ledger_row() { # ledger_row <mode> <plan_dir> <prev> <target> <released> <possible>
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$LEDGER_SEQ" "$(date -u -d "@$(( $(date +%s) + 28800 ))" +%Y-%m-%dT%H:%M:%S 2>/dev/null || date -u -r "$(( $(date +%s) + 28800 ))" +%Y-%m-%dT%H:%M:%S)" \
    "$1" "${2:--}" "$3" "$4" "$(tso_utc8 "$4" | cut -d' ' -f1-2 | tr ' ' T)" "${5:--}" "${6:--}" \
    "-" "-" "-" "-" "-" "pending" "-" >> "$LEDGER"
}
ledger_set() { # ledger_set <field-index-1-based> <value>: update the last row in place
  local col="$1" val="$2"
  awk -v r="$LEDGER_SEQ" -v c="$col" -v v="$val" 'BEGIN{FS=OFS="\t"} NR==r+1 {$c=v} {print}' "$LEDGER" > "$LEDGER.tmp" && mv "$LEDGER.tmp" "$LEDGER"
}
now_utc8() { date -u -d "@$(( $(date +%s) + 28800 ))" +%Y-%m-%dT%H:%M:%S 2>/dev/null || date -u -r "$(( $(date +%s) + 28800 ))" +%Y-%m-%dT%H:%M:%S; }

step_tag() { case "$1" in ''|*[!0-9]*) echo "$1";; *) echo "step=$1";; esac; }
json_tso() { tr -d '\n ' | grep -oE "\"$1\":\{\"tso\":\"[0-9]+\"" | sed -E 's/.*"tso":"([0-9]+)"/\1/'; }
barrier_tso() { tr -d '\n ' | grep -oE "\"barrier_id\":\"$RECOVERY_BARRIER\",\"barrier_ts\":\{\"tso\":\"[0-9]+\"" | sed -E 's/.*"tso":"([0-9]+)"/\1/' || true; }

wait_landing() {
  # The TiDB GC worker advances the safe point on its tidb_gc_run_interval tick (10 min),
  # so this can be a ten minute wait. Print every poll: a silent foreground command that
  # long is indistinguishable from a hung one, and this is the window the majors fire in.
  local target="$1" who="$2" t0 gc elapsed behind
  t0=$(date +%s)
  while :; do
    gc=$(tool show 2>/dev/null | json_tso gc_safe_point)
    elapsed=$(( $(date +%s) - t0 ))
    if [ -n "$gc" ] && [ "$gc" -ge "$target" ]; then log "$who LANDED gc_safe_point=$gc = $(tso_utc8 "$gc") after ${elapsed}s"; return 0; fi
    behind=$(awk -v t="$target" -v g="${gc:-0}" 'BEGIN{printf "%.1f", (t-g)/262144/1000/60}')
    log "$who waiting ${elapsed}s, gc_safe_point is ${behind} min short of the target"
    [ "$elapsed" -lt "$LAND_TIMEOUT_SEC" ] || { log "ABORT $who not landed after ${LAND_TIMEOUT_SEC}s (gc_safe_point=$gc = $(tso_utc8 "$gc")); check tidb_gc_life_time / other barriers"; return 1; }
    [ "${INTERRUPTED:-0}" = 1 ] && return 130
    sleep "$POLL_SEC"
  done
}

resolve_keyspace() {
  # PD apiv2 keyspace meta. The numeric id is what every TiKV endpoint below wants.
  local meta
  meta=$("${CURL[@]}" "$PD_ENDPOINTS/pd/api/v2/keyspaces/$KEYSPACE_NAME") || die "keyspace lookup failed for $KEYSPACE_NAME"
  KEYSPACE_ID=$(echo "$meta" | tr -d ' \n' | grep -oE '"id":[0-9]+' | head -1 | cut -d: -f2)
  [ -n "$KEYSPACE_ID" ] || die "cannot parse keyspace id from: $meta"
}

list_stores() {
  # "<id>=<status_address>" per line, state Up, no tiflash.
  local stores_json
  stores_json=$("${CURL[@]}" "$PD_ENDPOINTS/pd/api/v1/stores") || die "list stores failed"
  echo "$stores_json" | tr -d '\n ' | sed 's/{"store":{/\n{"store":{/g' | awk '
    /^\{"store":\{/ {
      id=""; addr=""; state=""; engine="";
      if (match($0, /"id":[0-9]+/)) id=substr($0, RSTART+5, RLENGTH-5);
      if (match($0, /"status_address":"[^"]+"/)) addr=substr($0, RSTART+18, RLENGTH-19);
      if (match($0, /"state_name":"[^"]+"/)) state=substr($0, RSTART+14, RLENGTH-15);
      if (match($0, /"key":"engine","value":"[^"]+"/)) engine=substr($0, RSTART+24, RLENGTH-25);
      if (id != "" && addr != "" && state == "Up" && engine != "tiflash") print id "=" addr;
    }'
}

dump_thresholds() {
  # Running values of the four gate knobs (and the knobs that set the step cadence)
  # from the first store's GET /config, so plan does not guess them.
  local first addr url cfg
  first=$(list_stores | head -1); addr="${first#*=}"; addr="${addr#http://}"; addr="${addr#https://}"; url="$SCHEME://$addr"
  cfg=$("${CURL[@]}" "$url/config") || return 1
  echo "$cfg" | python3 -c '
import json, re, sys
c = json.load(sys.stdin)
kv, rs, dfs = c.get("kvengine", {}), c.get("raftstore", {}), c.get("dfs", {})
def size(s):
    m = re.fullmatch(r"(\d+(?:\.\d+)?)([KMG]i?B)?", str(s))
    mult = {"KiB": 1024, "MiB": 1024**2, "GiB": 1024**3, "KB": 1000, "MB": 1000**2, "GB": 1000**3, None: 1}[m.group(2)]
    return int(float(m.group(1)) * mult)
print("TOMBS_COUNT=%s" % kv["compaction-tombs-count"])
print("TOMBS_RATIO=%s" % kv["compaction-tombs-ratio"])
print("OLD_DATA_SIZE=%s" % size(kv["compaction-old-data-size"]))
print("OLD_DATA_RATIO=%s" % kv["compaction-old-data-ratio"])
def secs(s):
    m = re.fullmatch(r"(\d+(?:\.\d+)?)(ms|s|m|h)?", str(s))
    return int(float(m.group(1)) * {"ms": 0.001, "s": 1, "m": 60, "h": 3600, None: 1}[m.group(2)] + 0.999)
print("UPDATE_GC_SAFE_POINT_SEC=%s" % secs(rs.get("update-gc-safe-point-interval", "1m")))
print("SPLIT_CHECK_TICK_SEC=%s" % secs(rs.get("split-region-check-tick-interval", "3s")))
print("# allow-fallback-local=%s max-background-jobs=%s" % (dfs.get("allow-fallback-local"), c.get("rocksdb", {}).get("max-background-jobs")))
' > "$WORKDIR/thresholds.env"
}

# ------------------------------------------------------------------ check
cmd_check() {
  local ok=1
  for b in bash curl awk python3; do
    if command -v "$b" >/dev/null 2>&1; then echo "ok   $b: $("$b" --version 2>&1 | head -1)"; else echo "MISS $b"; ok=0; fi
  done
  python3 -c "import json, csv, datetime, argparse" 2>/dev/null && echo "ok   python3 stdlib" || { echo "MISS python3 stdlib"; ok=0; }
  if [ "$CERT_DIR" != "none" ]; then
    for f in ca.crt tls.crt tls.key; do [ -r "$CERT_DIR/$f" ] && echo "ok   $CERT_DIR/$f" || { echo "MISS $CERT_DIR/$f"; ok=0; }; done
  fi
  "${CURL[@]}" "$PD_ENDPOINTS/pd/api/v1/version" >/dev/null && echo "ok   PD reachable $PD_ENDPOINTS" || { echo "FAIL PD unreachable"; ok=0; }
  resolve_keyspace
  echo "ok   keyspace $KEYSPACE_NAME id=$KEYSPACE_ID"
  local n; n=$(list_stores | grep -c '=' || true); echo "ok   Up TiKV stores: $n"
  dump_thresholds && echo "ok   thresholds from /config: $(tr '\n' ' ' < "$WORKDIR/thresholds.env")" || { echo "WARN could not read /config from a store; plan uses defaults"; }
  if [ -x "$TOOL" ]; then
    if tool show >/dev/null 2>"$WORKDIR/tool.err"; then echo "ok   $TOOL show works (arch $(uname -m))"; else echo "FAIL $TOOL: $(head -c 300 "$WORKDIR/tool.err")"; ok=0; fi
  else
    echo "MISS $TOOL (copy the pd-gc-barrier binary for $(uname -m) here)"; ok=0
  fi
  [ -n "${RECOVERY_BARRIER:-}" ] && echo "ok   RECOVERY_BARRIER=$RECOVERY_BARRIER" || echo "WARN RECOVERY_BARRIER not set (needed for step/run)"
  local sched; sched=$(sched_get)
  if [ -n "$sched" ]; then
    [ "$sched" -le "$SCHED_LIMIT" ] && echo "ok   region-schedule-limit $sched (<= $SCHED_LIMIT)" \
      || echo "WARN region-schedule-limit is $sched; run 'sched set $SCHED_LIMIT' before the advance and 'sched restore' after"
  else
    echo "WARN cannot read region-schedule-limit from PD"
  fi
  echo "workdir $WORKDIR"
  [ "$ok" = 1 ] && echo "CHECK PASSED" || { echo "CHECK FAILED"; return 1; }
}

# ------------------------------------------------------------------ collect
first_store() {
  # "<id> <addr>" of the first Up store PD lists, for the two dry runs.
  local lines count first
  lines=$(list_stores); count=$(echo "$lines" | grep -c '=' || true)
  [ "$count" -gt 0 ] || die "no Up TiKV stores"
  first=$(echo "$lines" | head -1)
  echo "${first%%=*} ${first#*=} $count"
}

dry_run_100_regions() {
  # What the per-shard fetch costs, measured on 100 shards of one store instead of
  # argued about. It reports only this script's own timings; whether the cluster felt
  # it is a question for the monitoring, not for a script running inside a pod.
  resolve_keyspace
  local sid addr count out
  read -r sid addr count <<< "$(first_store)"
  addr="${addr#http://}"; addr="${addr#https://}"
  log "DRY-RUN 100 regions on store=$sid of $count; nothing is written to the cluster or to $WORKDIR"
  out=$(python3 "$HERE/collect-shards.py" --probe 100 "$addr" "$CERT_DIR" \
          "$KEYSPACE_ID" "$COLLECT_BATCH" "$COLLECT_SLEEP_MS" /dev/null 2>&1) || { echo "$out" >&2; die "dry run failed on store $sid"; }
  while IFS= read -r line; do log "DRY-RUN ${line#PROBE }"; done <<< "$out"
  log "DRY-RUN $count stores in a full round"
}

dry_run_one_store() {
  # One whole store collected the way a round does it, for its real cost; the file is
  # thrown away so the dry run can never become the round a plan reads.
  resolve_keyspace
  local sid addr count tmp rc
  read -r sid addr count <<< "$(first_store)"
  log "DRY-RUN one store: store=$sid of $count; nothing is written to the cluster or to $WORKDIR"
  tmp=$(mktemp -d)
  mlog() { log "DRY-RUN $*"; }
  collect_store "$tmp" "$sid" "$addr"; rc=$?
  rm -rf "$tmp"
  [ "$rc" = 0 ] || die "dry run failed on store $sid"
  log "DRY-RUN $count stores in a full round"
}

collect_store() {
  # One store into $1, appending to that round's manifest. Returns non-zero on failure
  # and leaves no half-written file behind.
  #
  # Shard stats come from collect-shards.py: it lists the shards this store leads, then
  # fetches them one at a time over a reused connection, pausing every COLLECT_BATCH.
  # The whole-keyspace endpoint would answer in one 14 MB response that holds a
  # status-server thread throughout; this holds it for one shard at a time.
  local out="$1" sid="$2" addr="$3" url stat sz
  addr="${addr#http://}"; addr="${addr#https://}"; url="$SCHEME://$addr"
  if stat=$(python3 "$HERE/collect-shards.py" "$addr" "$CERT_DIR" "$KEYSPACE_ID" \
              "$COLLECT_BATCH" "$COLLECT_SLEEP_MS" "$out/store-$sid.json" 2>&1 >/dev/null); then
    sz=$(wc -c < "$out/store-$sid.json" | tr -d ' ')
    mlog "OK   store=$sid addr=$addr $stat bytes=$sz"
    return 0
  fi
  rm -f "$out/store-$sid.json"; mlog "FAIL store=$sid addr=$addr $stat"
  return 1
}

collect_round() {
  # Every Up store into a fresh round directory, so that every plan is cut from a single
  # point in time. Prints the directory. Non-zero when a store failed or a stop arrived;
  # such a round never becomes latest-stats, so plan cannot read partial data.
  local lines count; lines=$(list_stores); count=$(echo "$lines" | grep -c '=' || true)
  [ "$count" -gt 0 ] || die "no Up TiKV stores"
  # A plain timestamp collides with a round started in the same second.
  local out="$WORKDIR/stats-$(date -u +%Y%m%dT%H%M%SZ)" n=1
  while [ -e "$out" ]; do out="$WORKDIR/stats-$(date -u +%Y%m%dT%H%M%SZ)-$n"; n=$((n+1)); done
  mkdir -p "$out"
  local manifest="$out/manifest.txt"
  mlog() { echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] $*" | tee -a "$manifest" >&2; }
  mlog "collect start pd=$PD_ENDPOINTS keyspace=$KEYSPACE_NAME out=$out"
  mlog "keyspace_id=$KEYSPACE_ID keyspace_name=$KEYSPACE_NAME"
  mlog "stores=$count"
  echo "$lines" > "$out/stores.txt"

  local line sid failed=0 stopped=0
  for line in $lines; do
    # Check before each store, not only between steps: a full round is one store per
    # COLLECT_PAUSE_SEC, so waiting for it to end means a minute or more of a terminal
    # that looks like it ignored the stop.
    if [ "${INTERRUPTED:-0}" = 1 ]; then
      stopped=1; mlog "collect stopped before store ${line%%=*}; this round is discarded"
      break
    fi
    sid="${line%%=*}"
    collect_store "$out" "$sid" "${line#*=}" || failed=$((failed+1))
    sleep "$COLLECT_PAUSE_SEC"
  done

  [ "$stopped" = 1 ] && { echo "$out"; return 1; }
  mlog "collect end stores=$count failed=$failed"
  [ "$failed" = 0 ] && echo "$out" > "$WORKDIR/latest-stats"
  echo "$out"
  [ "$failed" = 0 ]
}

# ------------------------------------------------------------------ plan
cmd_plan() {
  # Collecting is the only part with a cost, planning is free, and a plan must always
  # come from data collected just now; so the two are one command. The dry runs measure
  # the cost of collecting and produce no plan.
  local args=()
  while [ $# -gt 0 ]; do case "$1" in
    --dry-run-100-regions) dry_run_100_regions; return $?;;
    --dry-run-one-store) dry_run_one_store; return $?;;
    --regions-per-step) check_regions_per_step "${2:-}"; args+=("$1" "$2"); shift 2;;
    *) args+=("$1"); shift;; esac; done
  [ -x "$TOOL" ] || die "plan: $TOOL is not executable; the current safe point comes from PD"
  resolve_keyspace
  local stats
  stats=$(collect_round) || die "plan: collect did not finish (see $stats/manifest.txt); refusing to plan on partial data"
  local thr=() sp=""
  sp=$(tool show 2>/dev/null | json_tso gc_safe_point)
  [ -n "$sp" ] || die "plan: cannot read gc_safe_point from PD"
  thr+=(--current-safe-point "$sp")
  log "PLAN current gc_safe_point from PD: $sp = $(tso_utc8 "$sp")"
  log "PLAN bounds: regions/step=$REGIONS_PER_STEP (hard cap $MAX_REGIONS_PER_STEP) max-possible/step=$MAX_POSSIBLE_REGIONS_PER_STEP hours/step=${FIRST_STEP_HOURS}h ramping x$RAMP to ${MAX_STEP_HOURS}h old-data-possible-fraction=$OLD_DATA_POSSIBLE_FRACTION"
  if [ -f "$WORKDIR/thresholds.env" ]; then
    source "$WORKDIR/thresholds.env"
    thr+=(--tombs-count "$TOMBS_COUNT" --tombs-ratio "$TOMBS_RATIO" --old-data-size "$OLD_DATA_SIZE" --old-data-ratio "$OLD_DATA_RATIO")
  fi
  # Base flags first: anything loop passes in "$args" repeats a flag and argparse keeps
  # the later one, so loop stays in control of the per-step bounds while it ramps them.
  # The hours cap is among the base flags because a plan read by hand has to be the plan
  # that gets pushed; without it the manual path would see a first step loop has no
  # intention of taking, and would lose the one bound that does not depend on our own
  # gate recompute.
  python3 "$HERE/gc-plan.py" --stats-dir "$stats" --keyspace-name "$KEYSPACE_NAME" \
    --end-lag-min "$END_LAG_MIN" --old-data-possible-fraction "$OLD_DATA_POSSIBLE_FRACTION" \
    --regions-per-step "$REGIONS_PER_STEP" --max-possible-regions "$MAX_POSSIBLE_REGIONS_PER_STEP" \
    --max-step-hours "$FIRST_STEP_HOURS" "${thr[@]}" "${args[@]}" || return $?
  echo "$stats/plan" > "$WORKDIR/latest-plan"
  echo "plan: $stats/plan" >&2
}

# ------------------------------------------------------------------ sched
sched_get() {
  "${CURL[@]}" "$PD_ENDPOINTS/pd/api/v1/config/schedule" | tr -d '\n ' \
    | grep -oE '"region-schedule-limit":[0-9]+' | head -1 | cut -d: -f2
}

sched_put() {
  # PD merges a partial schedule config, so this touches only the one knob.
  "${CURL[@]}" -X POST -H 'Content-Type: application/json' \
    -d "{\"region-schedule-limit\": $1}" "$PD_ENDPOINTS/pd/api/v1/config" >/dev/null
}

cmd_sched() {
  # Compaction frees space, PD then balances regions onto those stores and competes
  # with the download the advance is already causing. Hold the limit down while the
  # advance runs, put the cluster's own value back afterwards.
  local action="${1:-show}" value="${2:-}" cur orig_file="$WORKDIR/region-schedule-limit.orig"
  cur=$(sched_get) || die "cannot read region-schedule-limit from PD"
  [ -n "$cur" ] || die "PD did not report region-schedule-limit"
  case "$action" in
    show)
      echo "region-schedule-limit: $cur"
      [ -f "$orig_file" ] && echo "saved original: $(cat "$orig_file")" || echo "saved original: none (nothing to restore)"
      ;;
    set)
      [ -n "$value" ] || die "sched set: give a value, e.g. sched set $SCHED_LIMIT"
      echo "$value" | grep -Eq '^[0-9]+$' || die "sched set: '$value' is not a number"
      # Save the cluster's own value once, so restore cannot invent a number.
      [ -f "$orig_file" ] || { echo "$cur" > "$orig_file"; log "SCHED saved original region-schedule-limit=$cur"; }
      sched_put "$value" || die "sched set failed"
      cur=$(sched_get)
      [ "$cur" = "$value" ] || die "region-schedule-limit is $cur after the write, expected $value"
      log "SCHED region-schedule-limit -> $cur (original $(cat "$orig_file"))"
      ;;
    restore)
      [ -n "$value" ] || { [ -f "$orig_file" ] || die "sched restore: no saved original; pass the value explicitly"; value=$(cat "$orig_file"); }
      sched_put "$value" || die "sched restore failed"
      cur=$(sched_get)
      [ "$cur" = "$value" ] || die "region-schedule-limit is $cur after the write, expected $value"
      log "SCHED region-schedule-limit restored to $cur"
      ;;
    *) die "sched: show | set <N> | restore [N]" ;;
  esac
}

# ------------------------------------------------------------------ ledger
cmd_ledger() {
  # The audit table: one row per barrier write, ever, in this WORKDIR. --majors N marks
  # the newest row with what the worker logs showed, since the pod cannot see them.
  local majors=""
  while [ $# -gt 0 ]; do case "$1" in
    --majors) [ $# -ge 2 ] || die "ledger: missing value for --majors"; majors="$2"; shift 2;;
    *) die "ledger: unknown arg $1";; esac; done
  ledger_open
  if [ -n "$majors" ]; then
    echo "$majors" | grep -Eq '^[0-9]+$' || die "ledger: --majors '$majors' is not a number"
    [ "$LEDGER_SEQ" -gt 0 ] || die "ledger: no rows yet"
    LEDGER_SEQ=$(( LEDGER_SEQ - 1 )); ledger_set 16 "$majors"
    log "LEDGER row $LEDGER_SEQ majors_observed=$majors"
  fi
  column -t -s $'\t' "$LEDGER" 2>/dev/null || cat "$LEDGER"
}

# ------------------------------------------------------------------ safepoint-status
cmd_safepoint_status() {
  # PD is the authority on the barrier and the safe point. What each store has cached is
  # a Prometheus gauge, so reading it would mean scraping metrics; the stores converge
  # within one update-gc-safe-point-interval anyway.
  resolve_keyspace
  tool show | annotate_utc8
}

annotate_utc8() {
  # pd-gc-barrier prints UTC. Operators read the clock in UTC+8, so put that next to
  # every timestamp as a trailing comment; the JSON is for eyes here, not for parsing.
  while IFS= read -r line; do
    t=$(echo "$line" | grep -oE '"time": ?"[^"]+"' | sed -E 's/"time": ?"//; s/"$//')
    if [ -n "$t" ]; then
      # GNU date reads the ISO "T" as the military zone T (UTC-7); make the zone explicit.
      local8=$(date -u -d "$(echo "${t%Z}" | tr T ' ') UTC + 8 hours" +%Y-%m-%d\ %H:%M:%S 2>/dev/null)
      [ -n "$local8" ] && line="$line   # $local8 (UTC+8)"
    fi
    echo "$line"
  done
}



# ------------------------------------------------------------------ step
push_barrier() {
  # The only place this script writes to the cluster. Guards that never need a plan run
  # for every caller; the two count caps only apply when a plan row is backing the push,
  # which mode B does not have.
  local target="$1" tag="$2" released="${3:-}" possible="${4:-}"
  # Check the shape first. Comparing a non-number with -le makes bash complain about an
  # integer expression and then reports whichever guard happened to run, which sends the
  # reader after the wrong problem.
  echo "$target" | grep -Eq '^[1-9][0-9]*$' || die "$(step_tag "$tag") target '$target' is not a TSO; check row 1 of the plan"
  local max_tso=$(( ( $(date +%s) * 1000 - END_LAG_MIN * 60000 ) << 18 ))
  [ "$target" -le "$max_tso" ] || die "$(step_tag "$tag") target $target = $(tso_utc8 "$target") is newer than now-${END_LAG_MIN}min"
  local before txn cur out
  before=$(tool show) || die "show failed"
  log "$(step_tag "$tag") BEFORE $(echo "$before" | annotate_utc8 | tr -s '\n ' ' ')"
  txn=$(echo "$before" | json_tso txn_safe_point); cur=$(echo "$before" | barrier_tso)
  [ -n "$cur" ] || die "barrier $RECOVERY_BARRIER does not exist; create it per the runbook before advancing"
  # The safe point is held by the oldest barrier, so an older one left behind makes this
  # push land nowhere and the wait below time out 13 minutes later. Deleting it is a
  # manual runbook step, so say it and let the operator decide.
  local others; others=$(echo "$before" | tr -d '\n ' | grep -oE '"barrier_id":"[^"]+"' | sed 's/.*://;s/"//g' | grep -v "^$RECOVERY_BARRIER$" | tr '\n' ' ')
  [ -z "$others" ] || log "$(step_tag "$tag") WARN other barriers exist: $others; the safe point moves only when the oldest one does"
  # Never leave two steps outstanding. A barrier ahead of the safe point is a step still
  # landing, and a plan cut while that is true started from a safe point about to move,
  # so the answer is to wait for it and re-plan, not to push on top of it.
  local gc_now; gc_now=$(echo "$before" | json_tso gc_safe_point)
  [ -z "$gc_now" ] || [ "$cur" -le "$gc_now" ] || die "$(step_tag "$tag"): barrier $cur = $(tso_utc8 "$cur") has not landed yet (gc_safe_point=$gc_now = $(tso_utc8 "$gc_now")); wait for it, then re-plan"
  [ "$target" -ge "$txn" ] || die "$(step_tag "$tag") target $target = $(tso_utc8 "$target") < txn_safe_point $txn = $(tso_utc8 "$txn")"
  [ "$target" -gt "$cur" ] || die "$(step_tag "$tag") target $target = $(tso_utc8 "$target") <= current barrier $cur = $(tso_utc8 "$cur") (would not move forward)"
  if [ -n "$released" ]; then
    [ "$released" -le "$MAX_REGIONS_PER_STEP" ] || die "$(step_tag "$tag") would release $released regions, over MAX_REGIONS_PER_STEP=$MAX_REGIONS_PER_STEP"
    [ "${MAX_POSSIBLE_REGIONS_PER_STEP:-0}" = 0 ] || [ "$possible" -le "$MAX_POSSIBLE_REGIONS_PER_STEP" ] || die "$(step_tag "$tag") could fire up to $possible regions, over MAX_POSSIBLE_REGIONS_PER_STEP=$MAX_POSSIBLE_REGIONS_PER_STEP"
  fi
  # The signal handler only sets a flag, so re-check it here, after the round trips
  # above and immediately before the write.
  [ "${INTERRUPTED:-0}" = 1 ] && die "stopped before the set: interrupted"
  ledger_open
  local mode="plan"; [ -n "$released" ] || mode="advance-minutes"
  ledger_row "$mode" "${PLAN_DIR_FOR_LEDGER:-}" "$cur" "$target" "$released" "$possible"
  local who; who="$(step_tag "$tag") #$LEDGER_SEQ"
  log "$who SET $RECOVERY_BARRIER -> $target = $(tso_utc8 "$target")${released:+; plan releases $released regions, up to $possible if the old-data estimate is wrong}"
  out=$(tool set "$RECOVERY_BARRIER" "$target" --ttl never) || { ledger_set 10 "no"; ledger_set 15 "SET-FAILED"; log "$who SET FAILED; run safepoint-status before retrying (the write may have landed)"; return 1; }
  ledger_set 10 "yes"
  log "$who SET-OK $(echo "$out" | tr -d '\n ')"
  local t0 rc; t0=$(date +%s)
  wait_landing "$target" "$who"; rc=$?
  if [ "$rc" != 0 ]; then [ "$rc" = 130 ] && ledger_set 15 "INTERRUPTED" || ledger_set 15 "LAND-TIMEOUT"; return "$rc"; fi
  ledger_set 11 "$(now_utc8)"; ledger_set 12 "$(( $(date +%s) - t0 ))"
  settle "$target" "$who" "$t0"; rc=$?
  if [ "$rc" != 0 ]; then [ "$rc" = 130 ] && ledger_set 15 "INTERRUPTED" || ledger_set 15 "SETTLE-TIMEOUT"; return "$rc"; fi
  return 0
}

store_safe_point() {
  # The safe point this store has actually received, from its /metrics gauge. The
  # gauge is an f64, so the last digits of the TSO are rounded; compare at 1 s.
  "${CURL[@]}" "$SCHEME://$1/metrics" 2>/dev/null \
    | grep -F "tikv_raftstore_keyspace_gc_safe_points{keyspace_name=\"$KEYSPACE_NAME\"}" | awk '{printf "%.0f", $2}'
}

settle() {
  # A step returns only once its effects can be seen. LANDED proves the GC job ran; from
  # there each store refreshes the safe point from PD within update-gc-safe-point-interval
  # and its leaders check the gates on the next split-check tick. So poll every store's
  # gauge (its /metrics, no cert needed, at most one scrape per store per STORE_POLL_SEC)
  # until all hold the target, then wait one tick plus SETTLE_EXTRA_SEC for the majors
  # to reach the worker logs. No pipelining: the operator sees one step's effect before
  # the next set goes out.
  local target="$1" who="$2" t0="$3" tick=3 t1 line addr sid v n missing elapsed
  [ -f "$WORKDIR/thresholds.env" ] && tick=$(sed -n 's/^SPLIT_CHECK_TICK_SEC=//p' "$WORKDIR/thresholds.env")
  t1=$(date +%s)
  log "$who settling: polling every store's gc safe point gauge every ${STORE_POLL_SEC}s"
  while :; do
    [ "${INTERRUPTED:-0}" = 1 ] && return 130
    n=0; missing=""
    for line in $(list_stores); do
      sid="${line%%=*}"; addr="${line#*=}"; addr="${addr#http://}"; addr="${addr#https://}"; n=$((n+1))
      v=$(store_safe_point "$addr")
      # The gauge is an f64, so compare at second granularity.
      if [ -z "$v" ] || [ "$(( v / 262144 / 1000 ))" -lt "$(( target / 262144 / 1000 - 1 ))" ]; then missing="$missing $sid"; fi
    done
    elapsed=$(( $(date +%s) - t1 ))
    [ -z "$missing" ] && break
    log "$who waiting ${elapsed}s for stores$missing to pick up the safe point"
    [ "$elapsed" -lt "$STORE_SETTLE_TIMEOUT_SEC" ] || { log "ABORT $who stores$missing still on the old safe point after ${STORE_SETTLE_TIMEOUT_SEC}s; check their logs before the next step"; return 1; }
    sleep "$STORE_POLL_SEC"
  done
  log "$who all $n stores hold the safe point after ${elapsed}s; waiting ${tick:-3}s tick + ${SETTLE_EXTRA_SEC}s for the majors"
  sleep $(( ${tick:-3} + SETTLE_EXTRA_SEC ))
  ledger_set 13 "$(now_utc8)"; ledger_set 14 "$n/$n"; ledger_set 15 "SETTLED"
  log "$who SETTLED after $(( $(date +%s) - t0 ))s from the set: safe point $(tso_utc8 "$target") on all $n stores; any major this step releases has started by now; count them in the worker logs and check Clinic"
}

cmd_step() {
  # Always row 1 of the newest plan. Which step we are on is not something the operator
  # tracks: it is the barrier in PD plus the plan on disk. Letting a row be named would
  # let the barrier skip the rows in between, and the rule is to re-plan every step
  # anyway, so row 1 is the only row that is ever correct.
  local steps="" tag=1
  while [ $# -gt 0 ]; do case "$1" in
    --plan) [ $# -ge 2 ] || die "step: missing value for --plan"; steps="$2"; shift 2;;
    --tag) [ $# -ge 2 ] || die "step: missing value for --tag"; tag="$2"; shift 2;;
    *) die "step: unknown arg $1";; esac; done
  [ -n "$steps" ] || steps="$(cat "$WORKDIR/latest-plan" 2>/dev/null)/steps.csv"
  [ -f "$steps" ] || die "steps.csv not found: $steps (run plan first)"
  PLAN_DIR_FOR_LEDGER="$(dirname "$steps")"
  : "${RECOVERY_BARRIER:?set RECOVERY_BARRIER}"
  resolve_keyspace
  local row
  row=$(awk -F, 'NR==2' "$steps")
  [ -n "$row" ] || die "no steps in $steps"
  # Without this, Ctrl-C here just kills bash: the journal ends at SET-OK with no line
  # saying a person stopped it, and afterwards nobody can tell that from a crash.
  trap on_signal INT TERM
  push_barrier "$(echo "$row" | cut -d, -f2)" "$tag" "$(echo "$row" | cut -d, -f6)" "$(echo "$row" | cut -d, -f7)"
  local rc=$?
  trap - INT TERM
  return "$rc"
}

# ------------------------------------------------------------------ advance-minutes
advance_minutes() {
  # Mode B: no collection, no plan, no prediction. The only bound left is the clock
  # (push_barrier still refuses anything newer than now - END_LAG_MIN), so say so on
  # every push rather than once.
  local minutes="$1" tag="$2" cur target
  log "$tag advance-minutes $minutes: no plan checked; the region and max-possible caps do not apply"
  cur=$(tool show 2>/dev/null | barrier_tso)
  [ -n "$cur" ] || die "barrier $RECOVERY_BARRIER does not exist; create it per the runbook before advancing"
  target=$(( cur + ((minutes * 60000) << 18) ))
  if [ "${DRY_RUN:-0}" = 1 ]; then
    log "$tag DRY-RUN no set issued; would move the barrier to $target = $(tso_utc8 "$target")"
    return 0
  fi
  push_barrier "$target" "$tag"
}

check_minutes() {
  echo "$1" | grep -Eq '^[1-9][0-9]*$' || die "advance-minutes: '$1' is not a positive whole number of minutes"
}

cmd_advance_minutes() {
  local minutes=""
  while [ $# -gt 0 ]; do case "$1" in
    --dry-run) DRY_RUN=1; shift;;
    -*) die "advance-minutes: unknown arg $1";;
    *) minutes="$1"; shift;; esac; done
  [ -n "$minutes" ] || die "advance-minutes: give the minutes, e.g. advance-minutes 10"
  check_minutes "$minutes"
  : "${RECOVERY_BARRIER:?set RECOVERY_BARRIER}"
  resolve_keyspace
  trap on_signal INT TERM
  advance_minutes "$minutes" "advance-minutes"; local rc=$?
  trap - INT TERM
  return "$rc"
}

# ------------------------------------------------------------------ loop
INTERRUPTED=0
on_signal() { INTERRUPTED=1; log "INTERRUPTED by signal; no further set will be issued"; }

cmd_loop() {
  # Only flags that cannot widen a bound are accepted here; the rest live in the env file.
  local steps="" repeat="" minutes="" regions_per_step="$REGIONS_PER_STEP"
  while [ $# -gt 0 ]; do case "$1" in
    --steps) [ $# -ge 2 ] || die "loop: missing value for --steps"; steps="$2"; shift 2;;
    --repeat) [ $# -ge 2 ] || die "loop: missing value for --repeat"; repeat="$2"; shift 2;;
    --advance-minutes) [ $# -ge 2 ] || die "loop: missing value for --advance-minutes"; minutes="$2"; shift 2;;
    --dry-run) DRY_RUN=1; shift;;
    *) die "loop: unknown arg $1 (bounds are set in $ENV_FILE, not on the command line)";; esac; done
  # One step is the default in both modes, because it is the smallest thing run can do
  # and the operator asking for more should have to say so.
  # --steps counts plan+step rounds; --repeat counts advance-minutes pushes. One each.
  if [ -n "$minutes" ]; then
    [ -z "$steps" ] || die "loop: --steps does not apply with --advance-minutes; use --repeat"
    [ -n "$repeat" ] || repeat=1
    echo "$repeat" | grep -Eq '^[1-9][0-9]*$' || die "loop: --repeat '$repeat' is not a positive integer"
  else
    [ -z "$repeat" ] || die "loop: --repeat only applies with --advance-minutes; use --steps"
    [ -n "$steps" ] || steps=1
    echo "$steps" | grep -Eq '^[1-9][0-9]*$' || die "loop: --steps '$steps' is not a positive integer"
    repeat="$steps"
  fi
  local unit="steps" one="step"; [ -n "$minutes" ] && { unit="pushes"; one="push"; }
  [ -z "$minutes" ] || check_minutes "$minutes"
  check_regions_per_step "$regions_per_step"
  resolve_keyspace
  local sched; sched=$(sched_get)
  [ -z "$sched" ] || [ "$sched" -le "$SCHED_LIMIT" ] || log "LOOP WARN region-schedule-limit is $sched, not lowered to $SCHED_LIMIT; PD will balance regions onto the stores this advance frees space on"
  trap on_signal INT TERM
  log "LOOP up to $repeat $unit, regions_per_step=$regions_per_step max_possible=$MAX_POSSIBLE_REGIONS_PER_STEP hours=$FIRST_STEP_HOURS..$MAX_STEP_HOURS (x$RAMP) pid=$$ (Ctrl-C stops before the next set)"
  local i rc t0 stats prev="" summary backlog drift hours row
  hours="$FIRST_STEP_HOURS"
  local bar; bar=$(printf '=%.0s' $(seq 1 28))
  for i in $(seq 1 "$repeat"); do
    [ "$INTERRUPTED" = 1 ] && break
    # A banner per iteration: a loop's journal is long and the eye needs the seams.
    log "$bar LOOP $one $i/$repeat begins $bar"
    local shown pending gc_now
    shown=$(tool show 2>/dev/null)
    pending=$(echo "$shown" | barrier_tso); gc_now=$(echo "$shown" | json_tso gc_safe_point)
    if [ -n "$pending" ] && [ -n "$gc_now" ] && [ "$pending" -gt "$gc_now" ]; then
      log "LOOP barrier $pending = $(tso_utc8 "$pending") is still landing (gc_safe_point=$gc_now = $(tso_utc8 "$gc_now")), waiting before collecting"
      wait_landing "$pending" "LOOP pending"; rc=$?
      [ "$rc" = 0 ] || { [ "$INTERRUPTED" = 1 ] && break; trap - INT TERM; return "$rc"; }
    fi
    # Re-read the env file each step, so editing it is how you change anything mid-run.
    # Two dedicated hot-change files used to do this for two of the knobs; the file the
    # operator already edits does it for all of them, and is still the written record.
    if [ -f "$ENV_FILE" ]; then
      local was_r="$REGIONS_PER_STEP" was_h="$MAX_STEP_HOURS"
      source "$ENV_FILE"
      [ "$REGIONS_PER_STEP" = "$was_r" ] || { check_regions_per_step "$REGIONS_PER_STEP"; log "LOOP regions_per_step $was_r -> $REGIONS_PER_STEP (from $ENV_FILE)"; }
      [ "$MAX_STEP_HOURS" = "$was_h" ] || log "LOOP max_step_hours $was_h -> $MAX_STEP_HOURS (from $ENV_FILE)"
      regions_per_step="$REGIONS_PER_STEP"
      hours=$(awk -v h="$hours" -v m="$MAX_STEP_HOURS" 'BEGIN{printf "%.4g", (h>m ? m : h)}')
    fi
    if [ -n "$minutes" ]; then
      advance_minutes "$minutes" "LOOP push $i/$repeat"; rc=$?
      [ "$INTERRUPTED" = 1 ] && break
      [ "$rc" = 0 ] || { log "LOOP stopped at push $i rc=$rc"; trap - INT TERM; return "$rc"; }
      [ "${DRY_RUN:-0}" = 1 ] && break
      log "$bar LOOP push $i/$repeat done $bar"
      continue
    fi
    # lv2plus_max_ts moves whenever a shard gets an L1->L2 compaction, so every step
    # is cut from a fresh collection; the previous one gives the drift rate.
    local plan_args=(--regions-per-step "$regions_per_step" --max-possible-regions "$MAX_POSSIBLE_REGIONS_PER_STEP" --max-step-hours "$hours" --old-data-possible-fraction "$OLD_DATA_POSSIBLE_FRACTION")
    [ -n "$prev" ] && plan_args+=(--previous-stats "$prev")
    # Only the overview goes to /dev/null; run prints its own summary below. Errors stay
    # on stderr, because "plan failed, rc=1" with no reason is not a usable message.
    cmd_plan "${plan_args[@]}" >/dev/null; rc=$?
    [ "$INTERRUPTED" = 1 ] && break
    [ "$rc" = 0 ] || { log "LOOP stopped: plan failed before step $i (rc=$rc)"; trap - INT TERM; return "$rc"; }
    stats=$(cat "$WORKDIR/latest-stats")
    summary="$stats/plan/summary.json"
    backlog=$(python3 -c "import json;print(json.load(open('$summary'))['backlog'])")
    drift=$(python3 -c "import json;d=json.load(open('$summary')).get('drift');print('%s moved in %s min' % (d['shards_moved_later'], d['minutes']) if d else 'n/a')")
    log "LOOP step $i/$repeat: backlog=$backlog predicted / $(python3 -c "import json;print(json.load(open('$summary'))['backlog_possible'])") possible, drift since last collect: $drift, plan=$stats/plan"
    row=$(awk -F, 'NR==2 {print "releases " $6 " regions, up to " $7 " if the estimate is wrong, limited by " $8 ", span " $5 "h"}' "$stats/plan/steps.csv")
    log "LOOP next step: $row"
    local backlog_possible
    backlog_possible=$(python3 -c "import json;print(json.load(open('$summary'))['backlog_possible'])")
    if [ "$backlog" -le "$regions_per_step" ]; then
      if [ "${MAX_POSSIBLE_REGIONS_PER_STEP:-0}" != 0 ] && [ "$backlog_possible" -gt "$MAX_POSSIBLE_REGIONS_PER_STEP" ]; then
        log "LOOP backlog $backlog fits one step but $backlog_possible could still fire; keeping the barrier and continuing"
      else
        log "LOOP HANDOVER: backlog $backlog is within one step ($regions_per_step) and at most $backlog_possible could fire; normal GC can take over, delete the recovery barrier per the runbook"
        break
      fi
    fi
    if [ "${DRY_RUN:-0}" = 1 ]; then
      log "LOOP DRY-RUN no set issued; plan is at $stats/plan"
      break
    fi
    prev="$stats"
    cmd_step --plan "$stats/plan/steps.csv" --tag "LOOP step $i/$repeat"; rc=$?
    [ "$INTERRUPTED" = 1 ] && break
    [ "$rc" = 0 ] || { log "LOOP stopped at round $i rc=$rc; state: $(tool show 2>/dev/null | tr -d '\n ')"; trap - INT TERM; return "$rc"; }
        hours=$(awk -v h="$hours" -v r="$RAMP" -v m="$MAX_STEP_HOURS" 'BEGIN{v=h*r; if (v>m) v=m; printf "%.4g", v}')
    log "LOOP hours cap for the next step: $hours"
    log "$bar LOOP step $i/$repeat done $bar"
  done
  trap - INT TERM
  if [ "$INTERRUPTED" = 1 ]; then
    log "LOOP interrupted at step $i; state: $(tool show 2>/dev/null | tr -d '\n ')"
    return 130
  fi
  log "LOOP done after $one $i"
}

# ------------------------------------------------------------------ main
cmd="${1:-}"; shift || true
case "$cmd" in
  check) cmd_check "$@" ;;
  plan) cmd_plan "$@" ;;
  safepoint-status) cmd_safepoint_status "$@" ;;
  ledger) cmd_ledger "$@" ;;
  loop) cmd_loop "$@" ;;
  advance-minutes) cmd_advance_minutes "$@" ;;
  step) cmd_step "$@" ;;
  sched) cmd_sched "$@" ;;
  *) sed -n 2,36p "${BASH_SOURCE[0]}"; exit 2 ;;
esac
