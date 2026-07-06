#!/usr/bin/env bash
#
# kill-voter.sh — Kill a follower TiKV, verify cluster degradation & availability.
#
# Steps:
#   1. Find a sample region's leader store → the other store is the follower
#   2. Kill the follower store
#   3. Verify store process is dead
#   4. Verify cluster still serves reads/writes via TiDB
#   5. Verify remaining voter + witness forms quorum (leader exists)
#   6. Write a test row via TiDB SQL
#
# Usage: bash tests/chaos/manual/kill-voter.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

OVERALL_PASS=true

# ────────────────────────────────────────────────────────────────────
STEP "1) Discover cluster state"
# Pick the first region that has a leader from the region list
REGIONS_JSON="$(_pd_get "/pd/api/v1/regions")"
FIRST_REGION_ID="$(echo "$REGIONS_JSON" | jq -r '.regions[0].id')"
INFO "Using region $FIRST_REGION_ID as sample"

LEADER_STORE="$(get_leader_store "$FIRST_REGION_ID")"
INFO "Region $FIRST_REGION_ID leader is on store $LEADER_STORE"

# Determine the other store (the follower)
ALL_STORES="$(get_store_pids | cut -d: -f1)"
FOLLOWER_STORE=""
for s in $ALL_STORES; do
    if [ "$s" != "$LEADER_STORE" ]; then
        FOLLOWER_STORE="$s"
        break
    fi
done

if [ -z "$FOLLOWER_STORE" ]; then
    FAIL "Could not determine follower store (leader=$LEADER_STORE, stores=$ALL_STORES)"
    exit 1
fi

INFO "Leader store: $LEADER_STORE, Follower store: $FOLLOWER_STORE"
LEADER_PID="$(get_store_pids | grep "^$LEADER_STORE:" | cut -d: -f2)"
FOLLOWER_PID="$(get_store_pids | grep "^$FOLLOWER_STORE:" | cut -d: -f2)"
INFO "Leader PID: $LEADER_PID, Follower PID: $FOLLOWER_PID"

# ────────────────────────────────────────────────────────────────────
STEP "2) Kill follower store $FOLLOWER_STORE (PID $FOLLOWER_PID)"
kill_store "$FOLLOWER_STORE"

# ────────────────────────────────────────────────────────────────────
STEP "3) Verify store process is dead"
# Verify the process is no longer running
if [ ! -d "/proc/$FOLLOWER_PID" ]; then
    PASS "Store $FOLLOWER_STORE (PID $FOLLOWER_PID) process is dead"
else
    WARN "Store $FOLLOWER_STORE (PID $FOLLOWER_PID) still in /proc"
fi

# Wait a moment for PD to notice (PD may take time, but that's fine)
INFO "Waiting 3s for PD to observe the change ..."
sleep 3

# ────────────────────────────────────────────────────────────────────
STEP "4) Verify cluster is still available (read/write via TiDB)"
# First verify TiDB is up
if DB_RESULT="$(_mysql "SELECT 1")" && [ "$DB_RESULT" = "1" ]; then
    PASS "TiDB is reachable"
else
    FAIL "TiDB is NOT reachable"
    OVERALL_PASS=false
fi

# Read existing data
DB_RESULT="$(_mysql "SELECT val FROM chaos_test.t WHERE id=1" 2>/dev/null)" || DB_RESULT=""
if [ "$DB_RESULT" = "hello" ]; then
    PASS "Read existing data: val=hello"
else
    FAIL "Cannot read existing data (got: $DB_RESULT)"
    OVERALL_PASS=false
fi

# ────────────────────────────────────────────────────────────────────
STEP "5) Verify remaining voter + witness forms quorum (leader exists)"
# Check that our sample region still has a leader on the remaining store
if wait_for_region_healthy "$FIRST_REGION_ID" 15; then
    NEW_LEADER="$(get_leader_store "$FIRST_REGION_ID")"
    INFO "Region $FIRST_REGION_ID leader is now on store $NEW_LEADER"
    if [ "$NEW_LEADER" = "$LEADER_STORE" ]; then
        PASS "Leader remained on store $LEADER_STORE (expected)"
    else
        INFO "Leadership moved to store $NEW_LEADER"
    fi
else
    FAIL "No leader found for region $FIRST_REGION_ID after killing follower"
    OVERALL_PASS=false
fi

# ────────────────────────────────────────────────────────────────────
STEP "6) Write a test row via TiDB SQL"
if _mysql "REPLACE INTO chaos_test.t VALUES (2, 'kill-voter-test')" 2>/dev/null; then
    PASS "Write succeeded after follower kill"
else
    FAIL "Write FAILED after follower kill"
    OVERALL_PASS=false
fi

# Read it back
DB_RESULT="$(_mysql "SELECT val FROM chaos_test.t WHERE id=2" 2>/dev/null)" || DB_RESULT=""
if [ "$DB_RESULT" = "kill-voter-test" ]; then
    PASS "Read back written row: val=$DB_RESULT"
else
    FAIL "Could not read back written row (got: $DB_RESULT)"
    OVERALL_PASS=false
fi

# ────────────────────────────────────────────────────────────────────
echo ""
if [ "$OVERALL_PASS" = true ]; then
    PASS "=== kill-voter.sh ALL CHECKS PASSED ==="
    exit 0
else
    FAIL "=== kill-voter.sh SOME CHECKS FAILED ==="
    exit 1
fi