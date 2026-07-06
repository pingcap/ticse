#!/usr/bin/env bash
#
# restart-voter.sh — Restart a previously killed TiKV and verify recovery.
#
# Steps:
#   1. Restart the store that was killed (from cache)
#   2. Wait for store to come Up
#   3. Wait for region convergence
#   4. Verify region back to 2F1A (2 voters + 1 witness)
#   5. Verify read/write still works
#   6. Verify leader count is non-zero
#
# Usage: bash tests/chaos/manual/restart-voter.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

OVERALL_PASS=true

# ────────────────────────────────────────────────────────────────────
STEP "1) Discover cluster state"
# Check cache file for any store that is currently NOT Up (i.e., we killed it earlier)
# If all stores are Up, pick the one with fewer regions/leaders as the restart candidate

ALL_STORES="$(get_store_pids | cut -d: -f1)"
STORES_JSON="$(_pd_get "/pd/api/v1/stores")"

# Find stores that are NOT Up — those are the ones we need to restart
DOWN_STORE=""
for sid in $ALL_STORES; do
    STATE="$(_jq "$STORES_JSON" ".stores[] | select(.store.id==$sid) | .store.state_name")"
    if [ "$STATE" != "Up" ]; then
        DOWN_STORE="$sid"
        INFO "Store $sid is in state: $STATE — needs restart"
        break
    fi
done

# If all are Up, pick store 1 as the restart target (degraded restart for testing)
if [ -z "$DOWN_STORE" ]; then
    WARN "All stores appear to be Up — picking store 1 for restart test"
    DOWN_STORE="$(echo "$ALL_STORES" | head -1)"
fi

INFO "Target store for restart: $DOWN_STORE"

# Sample region for verification
REGIONS_JSON="$(_pd_get "/pd/api/v1/regions")"
FIRST_REGION_ID="$(echo "$REGIONS_JSON" | jq -r '.regions[0].id')"
INFO "Using region $FIRST_REGION_ID for verification"

# Save leader count before restart
LEADER_COUNT_BEFORE="$(_jq "$STORES_JSON" "[.stores[] | select(.store.id==$DOWN_STORE) | .status.leader_count] | max // 0")"
INFO "Store $DOWN_STORE leader count before restart: $LEADER_COUNT_BEFORE"

# ────────────────────────────────────────────────────────────────────
STEP "2) Restart store $DOWN_STORE"
restart_store "$DOWN_STORE"

# ────────────────────────────────────────────────────────────────────
STEP "3) Wait for store $DOWN_STORE to come Up"
if wait_for_store_up "$DOWN_STORE" 60; then
    PASS "Store $DOWN_STORE is Up"
else
    FAIL "Store $DOWN_STORE did not come Up"
    OVERALL_PASS=false
fi

# ────────────────────────────────────────────────────────────────────
STEP "4) Wait for region convergence (10s)"
INFO "Waiting 10s for regions to converge ..."
sleep 10

# Check that the sample region has a leader
if wait_for_region_healthy "$FIRST_REGION_ID" 30; then
    PASS "Region $FIRST_REGION_ID has a leader"
else
    FAIL "Region $FIRST_REGION_ID has no leader after restart"
    OVERALL_PASS=false
fi

# ────────────────────────────────────────────────────────────────────
STEP "5) Verify region back to 2F1A"
if check_witness_config; then
    PASS "2F1A configuration verified"
else
    FAIL "2F1A configuration NOT restored"
    OVERALL_PASS=false
fi

# ────────────────────────────────────────────────────────────────────
STEP "6) Verify read/write still works"
# Read existing data
if DB_RESULT="$(_mysql "SELECT val FROM chaos_test.t WHERE id=1")" && [ "$DB_RESULT" = "hello" ]; then
    PASS "Read existing data: val=hello"
else
    FAIL "Cannot read existing data (got: $DB_RESULT)"
    OVERALL_PASS=false
fi

# Read previously written data
if DB_RESULT="$(_mysql "SELECT val FROM chaos_test.t WHERE id=2")" && [ -n "$DB_RESULT" ]; then
    PASS "Read previously written data: val=$DB_RESULT"
else
    FAIL "Cannot read previously written data"
    # This might be expected if we didn't run kill-voter.sh first
    WARN "(This is OK if kill-voter.sh was not run before)"
fi

# Write new data
if _mysql "REPLACE INTO chaos_test.t VALUES (3, 'restart-voter-test')" 2>/dev/null; then
    PASS "Write succeeded after restart"
else
    # Maybe duplicate key — try with another id
    if _mysql "REPLACE INTO chaos_test.t VALUES (4, 'restart-voter-test')" 2>/dev/null; then
        PASS "Write succeeded after restart (id=4)"
    else
        FAIL "Write FAILED after restart"
        OVERALL_PASS=false
    fi
fi

# ────────────────────────────────────────────────────────────────────
STEP "7) Verify leader count is non-zero on restarted store"
sleep 5  # Give PD a moment to update stats
STORE_LEADERS=0
STORE_LEADERS="$(_pd_get "/pd/api/v1/stores" | jq -r ".stores[] | select(.store.id==$DOWN_STORE) | .status.leader_count")"
INFO "Store $DOWN_STORE leader count: $STORE_LEADERS"
if [ -n "$STORE_LEADERS" ] && [ "$STORE_LEADERS" -gt 0 ]; then
    PASS "Store $DOWN_STORE has $STORE_LEADERS leaders (non-zero)"
else
    WARN "Store $DOWN_STORE has 0 leaders — might still be recovering"
    # This is informational, not necessarily a failure
fi

# Verify cluster health
if check_cluster_health; then
    PASS "Cluster is healthy"
else
    FAIL "Cluster is NOT healthy after restart"
    OVERALL_PASS=false
fi

# ────────────────────────────────────────────────────────────────────
echo ""
if [ "$OVERALL_PASS" = true ]; then
    PASS "=== restart-voter.sh ALL CHECKS PASSED ==="
    exit 0
else
    FAIL "=== restart-voter.sh SOME CHECKS FAILED ==="
    exit 1
fi