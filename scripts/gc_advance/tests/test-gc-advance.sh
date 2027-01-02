#!/usr/bin/env bash
# End-to-end tests for gc-advance.sh against stub-cluster.py + stub-pd-gc-barrier.sh.
# Run: bash tests/test_gc-advance.sh   (needs python3; ~1 min)
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$HERE")"
T=$(mktemp -d /tmp/gc-advance-test.XXXXXX)
KS=10658480506726873193
PASS=0; FAIL=0
ok()   { PASS=$((PASS+1)); echo "PASS $1"; }
bad()  { FAIL=$((FAIL+1)); echo "FAIL $1"; echo "     $2"; }
expect_grep() { # <name> <pattern> <file>
  if grep -qE "$2" "$3"; then ok "$1"; else bad "$1" "pattern not found: $2 in $3"; fi
}
expect_no_grep() {
  if grep -qE "$2" "$3"; then bad "$1" "pattern must not appear: $2 in $3"; else ok "$1"; fi
}
cleanup() { [ -n "${SRV_PID:-}" ] && kill "$SRV_PID" 2>/dev/null; }
trap cleanup EXIT

# --- fixtures: fake shard stats, stub state, stub cluster ------------------
python3 "$ROOT/make-fake-stats.py" "$T/data" 200 --no-tie >/dev/null
STUCK=$(python3 -c "
import datetime as dt; t=dt.datetime.now(dt.timezone.utc)-dt.timedelta(days=59); print(int(t.timestamp()*1000)<<18)")
export STUB_STATE="$T/stub-state.json"
export STUB_FAIL_FILE="$T/stub-fail"
echo "{\"txn\": $STUCK, \"gc\": $STUCK, \"barrier\": 0, \"barrier_id\": \"\", \"shows_since_set\": 0}" > "$STUB_STATE"
python3 "$HERE/stub-cluster.py" "$T/data" "$KS" "$STUB_STATE" 3 > "$T/ports.txt" &
SRV_PID=$!
for i in $(seq 1 50); do grep -q PORTS "$T/ports.txt" 2>/dev/null && break; sleep 0.1; done
P1=$(awk '{print $2}' "$T/ports.txt")
mkdir -p "$T/bin" && cp "$ROOT/gc-advance.sh" "$ROOT/gc-plan.py" "$ROOT/collect-shards.py" "$T/bin/"
# POLL_SEC and friends are fixed in the script by design, so speed them up in the copy
# under test rather than reintroducing knobs that production must not have.
sed -i.bak -E -e 's/^POLL_SEC=[0-9]+/POLL_SEC=1/' -e 's/^WATCH_SEC=[0-9]+/WATCH_SEC=1/' \
  -e 's/^LAND_TIMEOUT_SEC=[0-9]+/LAND_TIMEOUT_SEC=15/' -e 's/^SETTLE_EXTRA_SEC=[0-9]+/SETTLE_EXTRA_SEC=1/' -e 's/^STORE_POLL_SEC=[0-9]+/STORE_POLL_SEC=1/' -e 's/^STORE_SETTLE_TIMEOUT_SEC=[0-9]+/STORE_SETTLE_TIMEOUT_SEC=5/' \
  "$T/bin/gc-advance.sh"
cat > "$T/bin/gc-advance.env" <<EOF
PD_ENDPOINTS=http://127.0.0.1:$P1
KEYSPACE_NAME=$KS
RECOVERY_BARRIER=recovery-test
CERT_DIR=none
TOOL=$HERE/stub-pd-gc-barrier.sh
WORKDIR=$T/work
BUDGET_MIB=100
EOF
# The pause is there to spare a real status server; against the stub it is dead time.
echo "COLLECT_PAUSE_SEC=0" >> "$T/bin/gc-advance.env"
chmod +x "$T/bin/gc-advance.sh" "$T/bin/gc-plan.py" "$T/bin/collect-shards.py"
# Invoked the way the handbook tells the operator to, so a missing +x or a bad shebang
# fails here rather than in the pod.
GA="$T/bin/gc-advance.sh"
J="$T/work/journal.log"
# The env file wins over the process environment by design, so a case that needs a
# different bound writes its own file and points GC_ADVANCE_ENV at it.
variant() { # variant <name> <KEY=VAL>...
  local f="$T/bin/env-$1"; shift
  cp "$T/bin/gc-advance.env" "$f"
  for kv in "$@"; do echo "$kv" >> "$f"; done
  echo "$f"
}

# --- check / collect / plan / status ----------------------------------------
$GA check > "$T/check.out" 2>&1
expect_grep "check passes on the stub cluster" "CHECK PASSED" "$T/check.out"
expect_grep "check reads thresholds from /config" "TOMBS_COUNT=10000" "$T/work/thresholds.env"
$GA plan --dry-run-100-regions > "$T/probe.out" 2>&1; rc=$?
[ "$rc" = 0 ] && ok "plan --dry-run-100-regions exits 0" || bad "plan --dry-run-100-regions exits 0" "$(tail -3 "$T/probe.out")"
expect_grep "the 100-region dry run touches one store only" "DRY-RUN 100 regions on store=[0-9]+ of 3" "$J"
expect_grep "the dry run lists the leader shards it will sample" "DRY-RUN active_lite .*leader shards" "$J"
expect_grep "the dry run times one shard, not the whole store" "DRY-RUN per shard: p50 .*p99 " "$J"
expect_grep "the dry run extrapolates the store from the sample" "DRY-RUN busy per store .*wall per store" "$J"
[ -z "$(ls -d "$T"/work/stats-* 2>/dev/null)" ] && ok "plan --dry-run-100-regions writes no stats dir" || bad "plan --dry-run-100-regions writes no stats dir" "$(ls -d "$T"/work/stats-*)"
$GA plan --dry-run-one-store > "$T/probe1.out" 2>&1; rc=$?
[ "$rc" = 0 ] && ok "plan --dry-run-one-store exits 0" || bad "plan --dry-run-one-store exits 0" "$(tail -3 "$T/probe1.out")"
expect_grep "the one-store dry run collects a whole store" "DRY-RUN OK   store=[0-9]+ .*shards=[0-9]+ .*secs=" "$J"
[ -z "$(ls -d "$T"/work/stats-* 2>/dev/null)" ] && [ ! -e "$T/work/latest-stats" ] && ok "plan --dry-run-one-store keeps nothing" || bad "plan --dry-run-one-store keeps nothing" "$(ls -d "$T"/work/stats-* 2>/dev/null)"

$GA plan --regions-per-step 10 > "$T/plan.out" 2>&1; rc=$?
[ "$rc" = 0 ] && ok "plan exits 0" || bad "plan exits 0" "$(tail -3 "$T/plan.out")"
STATS1=$(cat "$T/work/latest-stats")
[ "$(ls "$STATS1"/store-*.json | wc -l | tr -d ' ')" = 3 ] && ok "plan collected 3 store files (tiflash skipped)" || bad "plan collected 3 store files" "$(ls "$STATS1")"
expect_grep "plan writes steps.csv" "^1," "$STATS1/plan/steps.csv"
$GA safepoint-status > "$T/status.out" 2>&1
expect_grep "safepoint-status prints the barrier PD holds" "\"barrier_id\": \"recovery-test\"|barriers" "$T/status.out"

# --- step guards -------------------------------------------------------------
GC_ADVANCE_ENV=$(variant dry REGIONS_PER_STEP=5) $GA loop --steps 1 --dry-run > "$T/dry.out" 2>&1
expect_grep "dry-run issues no set" "LOOP DRY-RUN no set issued" "$J"
[ "$(python3 -c "import json;print(json.load(open('$STUB_STATE'))['barrier'])")" = 0 ] && ok "dry-run did not set" || bad "dry-run did not set" "barrier changed"
GC_ADVANCE_ENV=$(variant nb REGIONS_PER_STEP=5) $GA loop --steps 1 > "$T/nobarrier.out" 2>&1; rc=$?
[ "$rc" != 0 ] && ok "run refuses when the barrier does not exist" || bad "run refuses when the barrier does not exist" "rc=0"
expect_grep "missing barrier is journaled" "does not exist; create it per the runbook" "$J"
# create it the way the runbook does, outside the script
python3 -c "
import json;p='$STUB_STATE';st=json.load(open(p));st['barrier']=st['gc'];st['barrier_id']='recovery-test';json.dump(st,open(p,'w'))"
GC_ADVANCE_ENV=$(variant s1 REGIONS_PER_STEP=5) $GA loop --steps 1 > "$T/step1.out" 2>&1; rc=$?
[ "$rc" = 0 ] && ok "a step sets and lands" || bad "a step sets and lands" "$(tail -3 "$T/step1.out")"
expect_grep "the set is journaled" "LOOP step 1/1 #[0-9]+ SET-OK" "$J"
expect_grep "the landing is waited for" "LOOP step 1/1 #[0-9]+ LANDED gc_safe_point=" "$J"

# --- a plan read by hand is the plan that gets pushed -------------------------
# Standalone plan used to skip the hours cap, so the manual path saw a first step run
# would never take, and lost the only bound that does not rest on our own gate maths.
GC_ADVANCE_ENV=$(variant bounds FIRST_STEP_HOURS=0.25 REGIONS_PER_STEP=5) $GA plan > "$T/bounds.out" 2>&1
PDIR=$(awk '/^plan: /{print $2}' "$T/bounds.out" | tail -1)
BY=$(awk -F, 'NR==2{print $8}' "$PDIR/steps.csv")
[ "$BY" = "hours" ] && ok "standalone plan applies the hours cap" || bad "standalone plan applies the hours cap" "limited_by=$BY"

# --- run: re-collect + re-plan before every step -----------------------------
BEFORE=$(ls -d "$T"/work/stats-* | wc -l | tr -d ' ')
GC_ADVANCE_ENV=$(variant v0 REGIONS_PER_STEP=5) $GA loop --steps 2 > "$T/run.out" 2>&1; rc=$?
[ "$rc" = 0 ] && ok "loop --steps 2 exits 0" || bad "loop --steps 2 exits 0" "rc=$rc $(tail -3 "$T/run.out")"
AFTER=$(ls -d "$T"/work/stats-* | wc -l | tr -d ' ')
[ $((AFTER-BEFORE)) -eq 2 ] && ok "run collected once per step" || bad "run collected once per step" "new stats dirs: $((AFTER-BEFORE))"
expect_grep "run reports drift from the previous collection" "drift since last collect: [1-9][0-9]* moved" "$J"
SETS=$(grep -c "SET-OK" "$J")
[ "$SETS" = 3 ] && ok "run issued exactly two more sets" || bad "run issued exactly two more sets" "SET-OK count=$SETS"
LATEST=$(cat "$T/work/latest-plan")
T2=$(awk -F, 'NR==2{print $2}' "$LATEST/steps.csv")
expect_grep "second set used step 1 of the fresh plan" "SET-OK.*\"tso\":\"$T2\"" "$J"

# --- interruption: SIGINT while waiting for a landing ------------------------
BEFORE_SETS=$(grep -c "SET-OK" "$J")
# Job control on, else a non-interactive shell starts background jobs with SIGINT ignored
# and the script under test could never see the Ctrl-C.
set -m
STUB_LAND_AFTER=100000 GC_ADVANCE_ENV=$(variant v1 REGIONS_PER_STEP=5) $GA loop --steps 3 > "$T/int.out" 2>&1 &
RUN_PID=$!
set +m
for i in $(seq 1 100); do [ "$(grep -c "SET-OK" "$J")" -gt "$BEFORE_SETS" ] && break; sleep 0.2; done
kill -INT "$RUN_PID"; wait "$RUN_PID"; rc=$?
[ "$rc" = 130 ] && ok "interrupted run exits 130" || bad "interrupted run exits 130" "rc=$rc"
expect_grep "interruption journaled" "INTERRUPTED by signal; no further set" "$J"
[ "$(grep -c "SET-OK" "$J")" = $((BEFORE_SETS+1)) ] && ok "no set after the interrupt" || bad "no set after the interrupt" "$(grep -c SET-OK "$J") sets"
expect_grep "final state logged after interrupt" "LOOP interrupted at step 1; state:" "$J"

# --- resume after the interrupt: the pending barrier lands before collecting ---
# Reset the stub's landing counter so the pending barrier lands on the 2nd show, i.e. inside the wait.
python3 -c "import json;p='$STUB_STATE';st=json.load(open(p));st['shows_since_set']=0;json.dump(st,open(p,'w'))"
STUB_LAND_AFTER=2 GC_ADVANCE_ENV=$(variant v2 REGIONS_PER_STEP=5) $GA loop --steps 1 > "$T/resume.out" 2>&1; rc=$?
[ "$rc" = 0 ] && ok "run after an interrupt resumes cleanly" || bad "run after an interrupt resumes cleanly" "rc=$rc $(tail -2 "$T/resume.out")"
expect_grep "pending barrier is awaited before collecting" "LOOP barrier [0-9]+ = .*\\(UTC\\+8\\) is still landing" "$J"
expect_grep "pending barrier landed" "LOOP pending LANDED" "$J"


# --- step size: edited mid-run in the env file, hard cap via MAX_REGIONS_PER_STEP -----
GC_ADVANCE_ENV=$(variant cap4 MAX_REGIONS_PER_STEP=4) $GA plan --regions-per-step 5 > "$T/cap-plan.out" 2>&1; rc=$?
[ "$rc" != 0 ] && ok "plan refuses a step size over MAX_REGIONS_PER_STEP" || bad "plan refuses a step size over MAX_REGIONS_PER_STEP" "rc=0"
expect_grep "cap violation is journaled" "regions per step 5 exceeds MAX_REGIONS_PER_STEP=4" "$J"

# The env file is re-read before every step, so an edit between steps takes effect.
HOT=$(variant v3 MAX_POSSIBLE_REGIONS_PER_STEP=0 FIRST_STEP_HOURS=100000 MAX_STEP_HOURS=100000 REGIONS_PER_STEP=5)
( sleep 1; sed -i.bak 's/^REGIONS_PER_STEP=5$/REGIONS_PER_STEP=3/' "$HOT" ) &
EDIT_PID=$!
GC_ADVANCE_ENV=$HOT $GA loop --steps 2 > "$T/hot.out" 2>&1; rc=$?
wait "$EDIT_PID" 2>/dev/null
[ "$rc" = 0 ] && ok "run picks up an env edit mid-run" || bad "run picks up an env edit mid-run" "rc=$rc $(tail -2 "$T/hot.out")"
expect_grep "the edited step size is journaled" "LOOP regions_per_step 5 -> 3 \(from" "$J"
expect_grep "the edited size was used for the step" "plan releases 3 regions" "$J"

# --- the three limits, through run --------------------------------------------
GC_ADVANCE_ENV=$(variant v4 FIRST_STEP_HOURS=1 MAX_STEP_HOURS=2 REGIONS_PER_STEP=5) $GA loop --steps 1 > "$T/hours.out" 2>&1; rc=$?
[ "$rc" = 0 ] && ok "run with a lowered MAX_STEP_HOURS exits 0" || bad "run with a lowered MAX_STEP_HOURS exits 0" "rc=$rc $(tail -2 "$T/hours.out")"
expect_grep "the hours cap decided the step" "LOOP next step: .*limited by hours" "$J"
expect_grep "loop ramps the hours cap after a landed step" "LOOP hours cap for the next step: 1.5" "$J"

GC_ADVANCE_ENV=$(variant v5 FIRST_STEP_HOURS=100000 MAX_STEP_HOURS=100000 MAX_POSSIBLE_REGIONS_PER_STEP=3 REGIONS_PER_STEP=5) $GA loop --steps 1 > "$T/ceil.out" 2>&1
expect_grep "the ceiling decided the step" "LOOP next step: .*up to 3 if the estimate is wrong, limited by max-possible" "$J"

# --- handover: the backlog fits in one step AND the blast radius is clear ------
# A huge step size makes the whole backlog fit in one step. That alone is not enough:
# handing back while hundreds of regions could still fire drops the staging entirely.
GC_ADVANCE_ENV=$(variant hoblock MAX_REGIONS_PER_STEP=500 REGIONS_PER_STEP=500 MAX_POSSIBLE_REGIONS_PER_STEP=1) $GA loop --steps 1 > "$T/hoblock.out" 2>&1
expect_grep "handover waits while the blast radius is still large" "fits one step but [0-9]+ could still fire; keeping the barrier" "$J"
expect_no_grep "no handover was announced while regions could still fire" "LOOP HANDOVER" "$J"
GC_ADVANCE_ENV=$(variant handover MAX_REGIONS_PER_STEP=500 REGIONS_PER_STEP=500 MAX_POSSIBLE_REGIONS_PER_STEP=0) $GA loop --steps 1 > "$T/handover.out" 2>&1
expect_grep "handover condition stops the run" "LOOP HANDOVER: backlog [0-9]+ is within one step" "$J"

# --- step: push a reviewed row of a frozen plan -------------------------------
# The plan-then-approve-then-push flow: `plan` writes the table, a human reads it,
# `step K` pushes exactly that row. Same guards as run, no re-planning in between.
ENV_STEP=$(variant stepmode FIRST_STEP_HOURS=100000 MAX_STEP_HOURS=100000 MAX_POSSIBLE_REGIONS_PER_STEP=0 REGIONS_PER_STEP=5)
GC_ADVANCE_ENV=$ENV_STEP $GA plan --regions-per-step 5 > "$T/step-plan.out" 2>&1
SP=$(cat "$T/work/latest-plan")/steps.csv
ROW1=$(awk -F, 'NR==2{print $2}' "$SP")


GC_ADVANCE_ENV=$ENV_STEP $GA step > "$T/step-1.out" 2>&1; rc=$?
[ "$rc" = 0 ] && ok "step sets and lands" || bad "step sets and lands" "rc=$rc $(tail -3 "$T/step-1.out")"
expect_grep "step pushed exactly the row the operator read" "step=1 #[0-9]+ SET-OK.*\"tso\":\"$ROW1\"" "$J"
expect_grep "step polls every store before returning" "step=1 #[0-9]+ all 3 stores hold the safe point after [0-9]+s" "$J"
expect_grep "step returns settled" "step=1 #[0-9]+ SETTLED after [0-9]+s from the set: safe point .* on all 3 stores" "$J"
# --- ledger: one row per barrier write, completed by settle ---------------------
L="$T/work/steps.tsv"
[ -s "$L" ] && ok "ledger file exists" || bad "ledger file exists" "missing $L"
head -1 "$L" | grep -q "^seq	issued_utc8	mode	plan_dir	prev_barrier_tso	target_tso" && ok "ledger has the header" || bad "ledger has the header" "$(head -1 "$L")"
LAST=$(tail -1 "$L")
echo "$LAST" | awk -F'\t' '$3=="plan" && $10=="yes" && $15=="SETTLED" && $14=="3/3" && $6=="'"$ROW1"'" {ok=1} END{exit ok?0:1}' && ok "ledger row records mode, set, stores and outcome" || bad "ledger row records mode, set, stores and outcome" "$LAST"
SEQ_BEFORE=$(( $(wc -l < "$L") - 1 ))
GC_ADVANCE_ENV=$ENV_STEP $GA ledger --majors 2 > "$T/ledger.out" 2>&1; rc=$?
[ "$rc" = 0 ] && ok "ledger --majors exits 0" || bad "ledger --majors exits 0" "$(tail -2 "$T/ledger.out")"
[ "$(tail -1 "$L" | awk -F'\t' '{print $16}')" = 2 ] && ok "ledger --majors fills the newest row" || bad "ledger --majors fills the newest row" "$(tail -1 "$L")"
grep -q "SETTLED" "$T/ledger.out" && ok "ledger prints the table" || bad "ledger prints the table" "$(head -3 "$T/ledger.out")"
[ "$(( $(wc -l < "$L") - 1 ))" = "$SEQ_BEFORE" ] && ok "ledger --majors adds no row" || bad "ledger --majors adds no row" "rows changed"

# The plan is now stale: its row 1 is where the barrier already sits.
GC_ADVANCE_ENV=$ENV_STEP $GA step > "$T/step-back.out" 2>&1; rc=$?
[ "$rc" != 0 ] && ok "step refuses to move the barrier backwards" || bad "step refuses to move the barrier backwards" "rc=0"
expect_grep "the backwards attempt is journaled" "ABORT step=1 target [0-9]+ = .*\\(UTC\\+8\\) (< txn_safe_point|<= current barrier)" "$J"

GC_ADVANCE_ENV=$ENV_STEP $GA step --plan /nope/steps.csv > "$T/step-nofile.out" 2>&1; rc=$?
[ "$rc" != 0 ] && ok "step refuses a plan file that is not there" || bad "step refuses a plan file that is not there" "rc=0"

# Two steps must never be outstanding at once: push, do not let it land, push again.
python3 -c "import json;p='$STUB_STATE';st=json.load(open(p));st['shows_since_set']=0;json.dump(st,open(p,'w'))"
GC_ADVANCE_ENV=$ENV_STEP $GA plan --regions-per-step 5 >/dev/null 2>&1
STUB_LAND_AFTER=100000 GC_ADVANCE_ENV=$ENV_STEP timeout 20 $GA step > "$T/step-pend1.out" 2>&1
# plan calls show too, and a show is what lands a barrier in the stub.
STUB_LAND_AFTER=100000 GC_ADVANCE_ENV=$ENV_STEP $GA plan --regions-per-step 5 >/dev/null 2>&1
STUB_LAND_AFTER=100000 GC_ADVANCE_ENV=$ENV_STEP $GA step > "$T/step-pend2.out" 2>&1; rc=$?
[ "$rc" != 0 ] && ok "step refuses while the previous one has not landed" || bad "step refuses while the previous one has not landed" "rc=0"
expect_grep "the unlanded barrier is named in the refusal" "has not landed yet" "$J"
python3 -c "import json;p='$STUB_STATE';st=json.load(open(p));st['gc']=st['barrier'];st['txn']=st['barrier'];json.dump(st,open(p,'w'))"

# A plan cut under loose bounds must not be pushed once the bounds are tightened.
ENV_LOOSE=$(variant steploose FIRST_STEP_HOURS=100000 MAX_STEP_HOURS=100000 MAX_POSSIBLE_REGIONS_PER_STEP=0 REGIONS_PER_STEP=5)
GC_ADVANCE_ENV=$ENV_LOOSE $GA plan --regions-per-step 5 >/dev/null 2>&1
ENV_TIGHT=$(variant steptight FIRST_STEP_HOURS=100000 MAX_STEP_HOURS=100000 MAX_REGIONS_PER_STEP=1 REGIONS_PER_STEP=1)
GC_ADVANCE_ENV=$ENV_TIGHT $GA step > "$T/step-ceil.out" 2>&1; rc=$?
[ "$rc" != 0 ] && ok "step refuses a plan cut under looser bounds" || bad "step refuses a plan cut under looser bounds" "rc=0 $(tail -2 "$T/step-ceil.out")"

# --- advance-minutes: mode B, no collection, no plan -------------------
GC_ADVANCE_ENV=$(variant aheaddry X=1) $GA advance-minutes 15 --dry-run > "$T/ahead-dry.out" 2>&1; rc=$?
[ "$rc" = 0 ] && ok "advance-minutes --dry-run exits 0" || bad "advance-minutes --dry-run exits 0" "$(tail -2 "$T/ahead-dry.out")"
expect_grep "mode B says the caps do not apply" "no plan checked; the region and max-possible caps do not apply" "$J"
expect_grep "mode B dry-run issues no set" "DRY-RUN no set issued; would move the barrier to [0-9]+ = .*\\(UTC\\+8\\)" "$J"

BEFORE_SETS=$(grep -c "SET-OK" "$J")
BEFORE_B=$(python3 -c "import json;print(json.load(open('$STUB_STATE'))['barrier'])")
GC_ADVANCE_ENV=$(variant ahead) $GA advance-minutes 15 > "$T/ahead.out" 2>&1; rc=$?
[ "$rc" = 0 ] && ok "advance-minutes pushes and lands" || bad "advance-minutes pushes and lands" "$(tail -3 "$T/ahead.out")"
AFTER_B=$(python3 -c "import json;print(json.load(open('$STUB_STATE'))['barrier'])")
[ "$AFTER_B" = "$(( BEFORE_B + (15*60*1000 << 18) ))" ] && ok "the barrier moved by exactly 15 minutes" || bad "the barrier moved by exactly 15 minutes" "$BEFORE_B -> $AFTER_B"
[ "$(grep -c "SET-OK" "$J")" = "$((BEFORE_SETS+1))" ] && ok "advance-minutes issued exactly one set" || bad "advance-minutes issued exactly one set" "sets $(grep -c 'SET-OK' "$J")"
NEW_DIRS=$(ls -d "$T"/work/stats-* 2>/dev/null | wc -l | tr -d ' ')
GC_ADVANCE_ENV=$(variant ahead2) $GA loop --advance-minutes 15 --repeat 1 > "$T/ahead-loop.out" 2>&1; rc=$?
[ "$rc" = 0 ] && ok "loop --advance-minutes pushes once" || bad "loop --advance-minutes pushes once" "$(tail -3 "$T/ahead-loop.out")"
[ "$(ls -d "$T"/work/stats-* | wc -l | tr -d ' ')" = "$NEW_DIRS" ] && ok "mode B collects nothing" || bad "mode B collects nothing" "stats dirs changed"
GC_ADVANCE_ENV=$(variant aheadbad) $GA advance-minutes 15m > "$T/ahead-bad.out" 2>&1; rc=$?
[ "$rc" != 0 ] && ok "advance-minutes rejects a non-integer" || bad "advance-minutes rejects a non-integer" "rc=0"
GC_ADVANCE_ENV=$(variant mixflags) $GA loop --advance-minutes 5 --steps 2 > "$T/mix.out" 2>&1; rc=$?
[ "$rc" != 0 ] && ok "loop refuses --steps together with --advance-minutes" || bad "loop refuses --steps together with --advance-minutes" "rc=0"
GC_ADVANCE_ENV=$(variant mixflags2) $GA loop --repeat 2 --dry-run > "$T/mix2.out" 2>&1; rc=$?
[ "$rc" != 0 ] && ok "loop refuses --repeat without --advance-minutes" || bad "loop refuses --repeat without --advance-minutes" "rc=0"
[ "$rc" != 0 ] && ok "advance-minutes rejects a non-integer" || bad "advance-minutes rejects a non-integer" "rc=0"
GC_ADVANCE_ENV=$(variant zero) $GA loop --steps 0 > "$T/rounds-bad.out" 2>&1; rc=$?
[ "$rc" != 0 ] && ok "run rejects --steps 0" || bad "run rejects --steps 0" "rc=0"
GC_ADVANCE_ENV=$(variant one) $GA loop --dry-run > "$T/default-steps.out" 2>&1; rc=$?
[ "$rc" = 0 ] && ok "loop without --steps does one step" || bad "loop without --steps does one step" "rc=$rc"

# --- the four goals: what a stop, a bad plan row and a failed plan look like ----
# A plan row whose tso is not a number must say so. Reporting whichever numeric guard
# ran first sends the reader after the wrong problem.
HDR="step,target_tso,target_time_utc,target_time_cst,span_hours,released_regions,possible_regions,limited_by"
printf '%s\n1,notatso,x,x,0.50,0,0,test\n' "$HDR" > "$T/badrow.csv"
$GA step --plan "$T/badrow.csv" > "$T/badrow.out" 2>&1; rc=$?
[ "$rc" != 0 ] && ok "step refuses a plan row whose tso is not a number" || bad "step refuses a plan row whose tso is not a number" "rc=0"
expect_grep "the bad row is named as a bad row" "target 'notatso' is not a TSO" "$T/badrow.out"


# loop must pass on why plan refused. "plan failed, rc=1" alone is not actionable.
touch "$STUB_FAIL_FILE"
GC_ADVANCE_ENV=$(variant planerr) $GA plan > "$T/planerr.out" 2>&1; rc=$?
rm -f "$STUB_FAIL_FILE"
[ "$rc" != 0 ] && ok "plan refuses a round with a failed store" || bad "plan refuses a round with a failed store" "rc=0"
expect_grep "plan says the round is incomplete" "refusing to plan on partial data" "$T/planerr.out"

echo; echo "passed=$PASS failed=$FAIL  (workdir $T)"
[ "$FAIL" = 0 ]
