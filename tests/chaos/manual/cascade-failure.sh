#!/usr/bin/env bash
#
# cascade-failure.sh — Cascade failure test for 2F1A cluster.
#
# Phases:
#   1. Kill the follower store → cluster degrades but still serves
#   2. Kill the remaining voter (leader) → cluster becomes unavailable
#   3. Verify writes timeout, no split brain (≤1 leader per region)
#   4. Restart the second killed store → cluster becomes available (degraded)
#   5. Restart the first killed store → cluster returns to 2F1A
#
# Each phase is verified before proceeding to the next.
#
# Usage: bash tests/chaos/manual/cascade-failure.sh

set -euo pipefail
set +m  # disable job control to suppress "Killed" messages

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

OVERALL_PASS=true

# ────────────────────────────────────────────────────────────────────────
# Helper: check for split brain — each region should have ≤1 leader
check_no_split_brain() {
    local regions_json
    regions_json="$(_pd_get "/pd/api/v1/regions" 2>/dev/null || echo "")"
    if [ -z "$regions_json" ]; then
        FAIL "Cannot fetch regions from PD"
        return 1
    fi

    local dup=0
    for rid in $(echo "$regions_json" | jq -r '.regions[].id'); do
        local rjson
        rjson="$(_pd_get "/pd/api/v1/region/id/$rid" 2>/dev/null || echo "")"
        local leaders_in_peers
        leaders_in_peers="$(echo "$rjson" | jq '[.peers[] | select(.role_name == "Leader")] | length')"
        if [ "${leaders_in_peers:-0}" -gt 1 ]; then
            FAIL "Split brain: region $rid has $leaders_in_peers leaders!"
            dup=$((dup + 1))
        fi
    done

    if [ "$dup" -eq 0 ]; then
        PASS "No split brain detected — all regions have ≤1 leader"
        return 0
    else
        FAIL "Split brain detected in $dup regions"
        return 1
    fi
}

# ────────────────────────────────────────────────────────────────────────
STEP "Phase 0: Initial cluster state"
check_cluster_health
check_witness_config

# Pick sample region
REGIONS_JSON="$(_pd_get "/pd/api/v1/regions")"
FIRST_REGION_ID="$(echo "$REGIONS_JSON" | jq -r '.regions[0].id')"
INFO "Using region $FIRST_REGION_ID as sample"

LEADER_STORE="$(get_leader_store "$FIRST_REGION_ID")"
INFO "Region $FIRST_REGION_ID leader: store $LEADER_STORE"

ALL_STORES="$(get_store_pids | cut -d: -f1)"
FOLLOWER_STORE=""
for s in $ALL_STORES; do
    if [ "$s" != "$LEADER_STORE" ]; then
        FOLLOWER_STORE="$s"
        break
    fi
done
INFO "Leader: $LEADER_STORE, Follower: $FOLLOWER_STORE"

# ────────────────────────────────────────────────────────────────────────
STEP "Phase 1: Kill follower (store $FOLLOWER_STORE) → verify degradation"
kill_store "$FOLLOWER_STORE"
sleep 5

# Verify store is down
STATE="$(_pd_get "/pd/api/v1/stores" | \
    jq -r ".stores[] | select(.store.id==$FOLLOWER_STORE) | .store.state_name")"
if [ "$STATE" = "Up" ]; then
    FAIL "Store $FOLLOWER_STORE still Up after kill"
    OVERALL_PASS=false
else
    PASS "Store $FOLLOWER_STORE is $STATE"
fi

# Verify leader still serves
if wait_for_region_healthy "$FIRST_REGION_ID" 15; then
    PASS "Region $FIRST_REGION_ID has a leader — cluster degraded but serving"
else
    FAIL "Region $FIRST_REGION_ID has no leader after killing follower"
    OVERALL_PASS=false
fi

# Verify writes still work
if _mysql "REPLACE INTO chaos_test.t VALUES (10, 'cascade-p1')" 2>/dev/null; then
    PASS "Write succeeded in degraded mode (Phase 1)"
else
    FAIL "Write FAILED in degraded mode (Phase 1)"
    OVERALL_PASS=false
fi

# ────────────────────────────────────────────────────────────────────────
STEP "Phase 2: Kill the remaining voter (leader store $LEADER_STORE)"
kill_store "$LEADER_STORE"
sleep 5

# Both stores should now be down
STATE_L="$(_pd_get "/pd/api/v1/stores" | \
    jq -r ".stores[] | select(.store.id==$LEADER_STORE) | .store.state_name")"
STATE_F="$(_pd_get "/pd/api/v1/stores" | \
    jq -r ".stores[] | select(.store.id==$FOLLOWER_STORE) | .store.state_name")"
INFO "Leader store state: $STATE_L, Follower store state: $STATE_F"
if [ "$STATE_L" != "Up" ] && [ "$STATE_F" != "Up" ]; then
    PASS "Both stores are down — cluster unavailable"
else
    WARN "Some stores still Up: leader=$STATE_L, follower=$STATE_F"
fi

# ────────────────────────────────────────────────────────────────────────
STEP "Phase 3: Verify writes timeout and no split brain"

# 3a: Verify writes fail (timeout)
INFO "Attempting to write — expect timeout/failure ..."
DB_RESULT="$(_mysql "REPLACE INTO chaos_test.t VALUES (11, 'cascade-p3')" 2>&1)" || true
if [ -z "$DB_RESULT" ] || [ "$DB_RESULT" = "1" ]; then
    FAIL "Write SUCCEEDED unexpectedly when cluster should be unavailable"
    OVERALL_PASS=false
else
    PASS "Write correctly failed/timeout: $(echo "$DB_RESULT" | head -1)"
fi

# 3b: Verify reads may also fail
INFO "Attempting to read — expect timeout/failure ..."
DB_RESULT="$(_mysql "SELECT COUNT(*) FROM chaos_test.t" 2>&1)" || true
if [ -z "$DB_RESULT" ] || [ "$DB_RESULT" = "0" ] || [[ "$DB_RESULT" =~ ^[0-9]+$ ]]; then
    WARN "Read succeeded (unexpected but possible): $DB_RESULT"
else
    PASS "Read correctly failed: $(echo "$DB_RESULT" | head -1)"
fi

# 3c: Check for split brain — each region should have at most 1 leader
if check_no_split_brain; then
    PASS "No split brain detected"
else
    FAIL "Split brain detected!"
    OVERALL_PASS=false
fi

# ────────────────────────────────────────────────────────────────────────
STEP "Phase 4: Restart the leader store (store $LEADER_STORE) → degraded recovery"
restart_store "$LEADER_STORE"

if wait_for_store_up "$LEADER_STORE" 60; then
    PASS "Store $LEADER_STORE is Up"
else
    FAIL "Store $LEADER_STORE did not come Up"
    OVERALL_PASS=false
fi

INFO "Waiting 15s for region convergence ..."
sleep 15

# Verify cluster is available again in degraded mode
if wait_for_region_healthy "$FIRST_REGION_ID" 30; then
    PASS "Region $FIRST_REGION_ID has a leader — cluster recovered (degraded)"
else
    FAIL "Region $FIRST_REGION_ID still has no leader after restart"
    OVERALL_PASS=false
fi

# Verify writes work again
if _mysql "REPLACE INTO chaos_test.t VALUES (12, 'cascade-p4')" 2>/dev/null; then
    PASS "Write succeeded after leader restart (Phase 4)"
else
    FAIL "Write FAILED after leader restart (Phase 4)"
    OVERALL_PASS=false
fi

# ────────────────────────────────────────────────────────────────────────
STEP "Phase 5: Restart the follower store (store $FOLLOWER_STORE) → full recovery"
restart_store "$FOLLOWER_STORE"

if wait_for_store_up "$FOLLOWER_STORE" 60; then
    PASS "Store $FOLLOWER_STORE is Up"
else
    FAIL "Store $FOLLOWER_STORE did not come Up"
    OVERALL_PASS=false
fi

INFO "Waiting 20s for full region convergence ..."
sleep 20

# Verify cluster health
if check_cluster_health; then
    PASS "Cluster is healthy"
else
    FAIL "Cluster is NOT healthy after full restart"
    OVERALL_PASS=false
fi

# Verify 2F1A config
if check_witness_config; then
    PASS "2F1A configuration fully restored"
else
    FAIL "2F1A configuration NOT restored"
    OVERALL_PASS=false
fi

# Final read/write verification
DB_RESULT="$(_mysql "SELECT val FROM chaos_test.t WHERE id=10" 2>/dev/null)" || DB_RESULT=""
if [ "$DB_RESULT" = "cascade-p1" ]; then
    PASS "Read back Phase 1 data"
else
    WARN "Cannot read Phase 1 data (got: $DB_RESULT)"
fi

if _mysql "REPLACE INTO chaos_test.t VALUES (13, 'cascade-p5-done')" 2>/dev/null; then
    PASS "Write succeeded after full recovery (Phase 5)"
else
    FAIL "Write FAILED after full recovery (Phase 5)"
    OVERALL_PASS=false
fi

# ────────────────────────────────────────────────────────────────────────
echo ""
if [ "$OVERALL_PASS" = true ]; then
    PASS "=== cascade-failure.sh ALL PHASES PASSED ==="
    exit 0
else
    FAIL "=== cascade-failure.sh SOME CHECKS FAILED ==="
    exit 1
fi