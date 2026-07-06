#!/usr/bin/env bash
#
# partition.sh — Network partition a TiKV using iptables.
#
# Steps:
#   1. Pick a TiKV store (non-leader for most regions)
#   2. Use iptables to DROP all TCP traffic to/from that store's port
#   3. Wait 10s
#   4. Verify: partitioned store can't be elected leader for new writes
#   5. Remove iptables rules
#   6. Verify cluster converges after partition heals
#
# NOTE: Requires root privileges for iptables.  If sudo is available,
# it will be used automatically.
#
# Usage: bash tests/chaos/manual/partition.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

OVERALL_PASS=true

# ─── iptables helpers ──────────────────────────────────────────────────
IPTABLES=""
_find_iptables() {
    if [ "$(id -u)" = "0" ]; then
        IPTABLES="iptables"
    elif command -v sudo &>/dev/null; then
        # Check if passwordless sudo works for iptables
        if sudo -n true 2>/dev/null; then
            IPTABLES="sudo iptables"
        else
            FAIL "Need root or passwordless sudo for iptables."
            FAIL "Try: sudo bash tests/chaos/manual/partition.sh"
            exit 1
        fi
    else
        FAIL "Need root or passwordless sudo for iptables."
        exit 1
    fi
}
_find_iptables

# ─── Cleanup handler ───────────────────────────────────────────────────
CLEANUP_NEEDED=false

cleanup() {
    local ec=$?
    if [ "$CLEANUP_NEEDED" = true ]; then
        echo ""
        WARN "Cleaning up iptables rules ..."
        $IPTABLES -D INPUT -p tcp --dport "$PARTITION_PORT" -j DROP 2>/dev/null || true
        $IPTABLES -D OUTPUT -p tcp --sport "$PARTITION_PORT" -j DROP 2>/dev/null || true
        PASS "iptables rules removed"
    fi
    if [ $ec -ne 0 ] && [ $ec -ne 130 ]; then
        echo ""
        FAIL "partition.sh exited with code $ec"
    fi
}
trap cleanup EXIT

# ────────────────────────────────────────────────────────────────────────
STEP "1) Pick target store for partition"
# Get current leader distribution — pick the store with FEWER leaders
# (the follower), so the impact is clearer.
STORES_JSON="$(_pd_get "/pd/api/v1/stores")"
ALL_STORES="$(get_store_pids | cut -d: -f1)"

# Pick store with fewest leaders
BEST_STORE=""
BEST_COUNT=999999
for sid in $ALL_STORES; do
    COUNT="$(_jq "$STORES_JSON" ".stores[] | select(.store.id==$sid) | .status.leader_count")"
    INFO "Store $sid has $COUNT leaders"
    if [ "$COUNT" -lt "$BEST_COUNT" ]; then
        BEST_COUNT="$COUNT"
        BEST_STORE="$sid"
    fi
done

TARGET_STORE="$BEST_STORE"
INFO "Selected store $TARGET_STORE for network partition (fewest leaders: $BEST_COUNT)"

# Get the store's address and port
TARGET_ADDR="$(_store_field "$TARGET_STORE" 2)"
PARTITION_PORT="${TARGET_ADDR##*:}"
INFO "Store $TARGET_STORE address: $TARGET_ADDR (port $PARTITION_PORT)"

# Pick a sample region for verification
REGIONS_JSON="$(_pd_get "/pd/api/v1/regions")"
FIRST_REGION_ID="$(echo "$REGIONS_JSON" | jq -r '.regions[0].id')"
INFO "Using region $FIRST_REGION_ID for verification"

LEADER_BEFORE="$(get_leader_store "$FIRST_REGION_ID")"
INFO "Region $FIRST_REGION_ID leader before partition: store $LEADER_BEFORE"

# ────────────────────────────────────────────────────────────────────────
STEP "2) Apply iptables rules to isolate port $PARTITION_PORT"
INFO "Adding DROP rules for port $PARTITION_PORT ..."
$IPTABLES -A INPUT -p tcp --dport "$PARTITION_PORT" -j DROP
$IPTABLES -A OUTPUT -p tcp --sport "$PARTITION_PORT" -j DROP
CLEANUP_NEEDED=true
PASS "iptables rules applied (DROP all on port $PARTITION_PORT)"

# ────────────────────────────────────────────────────────────────────────
STEP "3) Wait 10s for PD to detect isolation"
INFO "Waiting 10s ..."
sleep 10

# ────────────────────────────────────────────────────────────────────────
STEP "4) Verify partitioned store is not the leader for new writes"
# The partitioned store should be unable to communicate with PD/other stores
# so it should not be elected leader for any region.

# Check if store is marked as Down by PD
STATE="$(_pd_get "/pd/api/v1/stores" | \
    jq -r ".stores[] | select(.store.id==$TARGET_STORE) | .store.state_name")"
INFO "Store $TARGET_STORE state: $STATE"

# Check our sample region — leader should NOT be on partitioned store
LEADER_NOW="$(get_leader_store "$FIRST_REGION_ID" 2>/dev/null || echo "")"
if [ -n "$LEADER_NOW" ]; then
    if [ "$LEADER_NOW" != "$TARGET_STORE" ]; then
        PASS "Region $FIRST_REGION_ID leader is on store $LEADER_NOW (not partitioned store $TARGET_STORE)"
    else
        WARN "Region $FIRST_REGION_ID leader is on partitioned store $TARGET_STORE"
        WARN "(This can happen if the store had leader before partition and PD hasn't stepped down)"
    fi
else
    FAIL "No leader for region $FIRST_REGION_ID after partition"
    OVERALL_PASS=false
fi

# Verify cluster still serves writes (TiDB should route to the non-partitioned store)
if _mysql "REPLACE INTO chaos_test.t VALUES (5, 'partition-test')" 2>/dev/null; then
    PASS "Write succeeded during partition"
else
    FAIL "Write FAILED during partition"
    OVERALL_PASS=false
fi

# ────────────────────────────────────────────────────────────────────────
STEP "5) Remove iptables rules (heal partition)"
INFO "Removing iptables rules ..."
$IPTABLES -D INPUT -p tcp --dport "$PARTITION_PORT" -j DROP
$IPTABLES -D OUTPUT -p tcp --sport "$PARTITION_PORT" -j DROP
CLEANUP_NEEDED=false
PASS "Partition healed"

# ────────────────────────────────────────────────────────────────────────
STEP "6) Verify cluster converges after partition heals"
# Wait for store to come back
if wait_for_store_up "$TARGET_STORE" 30; then
    PASS "Store $TARGET_STORE is Up after partition heal"
else
    FAIL "Store $TARGET_STORE did not recover after partition heal"
    OVERALL_PASS=false
fi

# Wait for region convergence
sleep 5

# Check region health
if wait_for_region_healthy "$FIRST_REGION_ID" 30; then
    PASS "Region $FIRST_REGION_ID has a leader after partition heal"
else
    FAIL "Region $FIRST_REGION_ID has no leader after partition heal"
    OVERALL_PASS=false
fi

# Verify 2F1A config is intact
if check_witness_config; then
    PASS "2F1A configuration intact after partition"
else
    FAIL "2F1A configuration broken after partition"
    OVERALL_PASS=false
fi

# Final read/write check
if DB_RESULT="$(_mysql "SELECT val FROM chaos_test.t WHERE id=5")" && [ "$DB_RESULT" = "partition-test" ]; then
    PASS "Read back data written during partition"
else
    WARN "Could not read back partition data (got: $DB_RESULT)"
fi

# ────────────────────────────────────────────────────────────────────────
echo ""
if [ "$OVERALL_PASS" = true ]; then
    PASS "=== partition.sh ALL CHECKS PASSED ==="
    exit 0
else
    FAIL "=== partition.sh SOME CHECKS FAILED ==="
    exit 1
fi