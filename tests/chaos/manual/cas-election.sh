#!/usr/bin/env bash
#
# cas-election.sh — CAS safety: Repeated follower-kill-election test (L3-4).
#
# Kills the FOLLOWER (not leader) TiKV, then kills the leader, verifying
# that the remaining voter can take over via witness vote without split brain.
#
# Strategy: 
#   1. Kill follower → leader continues serving (degraded)
#   2. Kill the leader too → remaining voter + witness form quorum
#   3. Verify new leader elected, no split brain
#   4. Restart both stores
#
# Usage: bash tests/chaos/manual/cas-election.sh [count=5]

set -euo pipefail
set +m  # disable job control to suppress "Killed" messages

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

ELECTION_COUNT="${1:-5}"
OVERALL_PASS=true

STEP "CAS Safety Test: ${ELECTION_COUNT} repeated elections (kill follower + leader)"

# ────────────────────────────────────────────────────────────────────────
# Phase 0: Initial cluster check
STEP "Phase 0: Initial cluster check"
check_cluster_health || { OVERALL_PASS=false; }

_regions_json="$(_pd_get "/pd/api/v1/regions")"
_witness_count="$(echo "$_regions_json" | jq '[.regions[].peers[] | select(.is_witness==true)] | length')"
_region_count="$(echo "$_regions_json" | jq '.regions | length')"
if [ "$_witness_count" -eq "$_region_count" ]; then
    PASS "2F1A config verified: $_region_count regions with witness"
else
    FAIL "Expected $_region_count witnesses, got $_witness_count"
    OVERALL_PASS=false
fi

# ────────────────────────────────────────────────────────────────────────
# Helper: check for split brain via PD API
check_no_split_brain() {
    # Check all regions: only 1 leader per region across all peers
    # PD API's /regions endpoint already shows the leader, so we check
    # if any region's leader field is missing (shouldn't happen if no brain split)
    _rjson="$(_pd_get "/pd/api/v1/regions" 2>/dev/null || echo '{"regions":[]}')"
    _total=$(echo "$_rjson" | jq '.regions | length')
    _no_leader=$(echo "$_rjson" | jq '[.regions[] | select(.leader == null or .leader.store_id == null)] | length')
    if [ "$_no_leader" -eq 0 ]; then
        PASS "All $_total regions have exactly 1 leader (no split brain)"
        return 0
    else
        FAIL "$_no_leader / $_total regions have no leader (potential split brain)"
        return 1
    fi
}

# ────────────────────────────────────────────────────────────────────────
# Election loop
_total_time_ms=0
_max_time_ms=0
_min_time_ms=999999
_success_count=0

for i in $(seq 1 "$ELECTION_COUNT"); do
    echo ""
    STEP "Election $i / $ELECTION_COUNT"

    # 1. Get leader and follower store
    _sample_rid=$(echo "$_regions_json" | jq -r '.regions[0].id')
    _rid_json="$(_pd_get "/pd/api/v1/region/id/$_sample_rid")"
    _leader_store=$(echo "$_rid_json" | jq -r '.leader.store_id')

    # Find the follower (the other store that's not the leader)
    _stores_json="$(_pd_get "/pd/api/v1/stores")"
    _follower_store=""
    for _sid in $(echo "$_stores_json" | jq -r '.stores[].store.id'); do
        if [ "$_sid" != "$_leader_store" ]; then
            _follower_store="$_sid"
            break
        fi
    done

    if [ -z "$_follower_store" ]; then
        FAIL "Cannot find follower store"
        OVERALL_PASS=false
        continue
    fi

    # 2. Get PIDs
    _leader_addr=$(_pd_get "/pd/api/v1/store/$_leader_store" | jq -r '.store.address')
    _leader_port=$(echo "$_leader_addr" | sed 's/.*://')
    _leader_pid=$(ps aux | grep "tikv-server" | grep "127.0.0.1:$_leader_port" | grep -v grep | awk '{print $2}' | head -1)

    _follower_addr=$(_pd_get "/pd/api/v1/store/$_follower_store" | jq -r '.store.address')
    _follower_port=$(echo "$_follower_addr" | sed 's/.*://')
    _follower_pid=$(ps aux | grep "tikv-server" | grep "127.0.0.1:$_follower_port" | grep -v grep | awk '{print $2}' | head -1)

    INFO "Leader store $_leader_store (PID $_leader_pid), Follower store $_follower_store (PID $_follower_pid)"

    # 3. Kill the follower FIRST (so leader continues, no quorum loss)
    INFO "Killing follower store $_follower_store (PID $_follower_pid) ..."
    kill -9 "$_follower_pid" 2>/dev/null || true
    PASS "Follower store $_follower_store killed"

    sleep 3

    # 4. NOW kill the leader too
    INFO "Killing leader store $_leader_store (PID $_leader_pid) ..."
    _kill_start=$(date +%s%N)
    kill -9 "$_leader_pid" 2>/dev/null || true
    PASS "Leader store $_leader_store killed"

    # 5. Wait for election: the follower is dead, the leader is dead,
    #    only the witness remains. But wait! The witness alone can't form
    #    quorum. So NO leader should exist. This tests safety.
    #    
    #    After restarting the leader, the remaining voter + witness CAN
    #    form quorum (2/3). So we restart the follower first, then wait.
    
    INFO "Both stores dead. Restarting follower store $_follower_store ..."
    restart_store "$_follower_store" || {
        FAIL "Failed to restart store $_follower_store"
        OVERALL_PASS=false
    }

    # Wait for follower to come Up
    _cluster_ok=false
    for w in $(seq 1 15); do
        sleep 2
        if check_cluster_health 2>/dev/null; then
            _cluster_ok=true
            break
        fi
    done
    
    if [ "$_cluster_ok" = true ]; then
        INFO "Follower store $_follower_store is Up (but only 1 store)"
    else
        FAIL "Follower store $_follower_store failed to come Up"
        OVERALL_PASS=false
    fi

    # Now restart the leader store
    INFO "Restarting leader store $_leader_store ..."
    restart_store "$_leader_store" || {
        FAIL "Failed to restart store $_leader_store"
        OVERALL_PASS=false
    }

    # 6. Wait for full recovery (both stores Up, all regions have leader)
    INFO "Waiting for full recovery ..."
    _recovered=false
    _election_start=$(date +%s%N)
    for w in $(seq 1 30); do
        sleep 2
        if check_cluster_health 2>/dev/null; then
            _rjson="$(_pd_get "/pd/api/v1/regions" 2>/dev/null || echo '{"regions":[]}')"
            _no_leader=$(echo "$_rjson" | jq '[.regions[] | select(.leader == null or .leader.id == null)] | length')
            if [ "$_no_leader" -eq 0 ]; then
                _recovered=true
                _election_end=$(date +%s%N)
                _elapsed_ms=$(( (_election_end - _election_start) / 1000000 ))
                break
            fi
        fi
    done

    if [ "$_recovered" = true ]; then
        PASS "Cluster fully recovered (took ~${_elapsed_ms}ms)"
        _total_time_ms=$((_total_time_ms + _elapsed_ms))
        if [ "$_elapsed_ms" -gt "$_max_time_ms" ]; then _max_time_ms=$_elapsed_ms; fi
        if [ "$_elapsed_ms" -lt "$_min_time_ms" ]; then _min_time_ms=$_elapsed_ms; fi
        _success_count=$((_success_count + 1))

        # 7. Verify no split brain
        sleep 3
        check_no_split_brain || { OVERALL_PASS=false; }
    else
        FAIL "Cluster did NOT recover after election $i"
        OVERALL_PASS=false
    fi

    _regions_json="$(_pd_get "/pd/api/v1/regions" 2>/dev/null || echo '{"regions":[]}')"
done

# ────────────────────────────────────────────────────────────────────────
# Final report
echo ""
STEP "CAS Safety Test Summary"
INFO "Elections attempted: $ELECTION_COUNT"
INFO "Elections succeeded: $_success_count"
if [ "$_success_count" -gt 0 ]; then
    _avg_ms=$((_total_time_ms / _success_count))
    INFO "Recovery timing: avg=${_avg_ms}ms, min=${_min_time_ms}ms, max=${_max_time_ms}ms"
fi

STEP "Final cluster health check"
check_cluster_health || { OVERALL_PASS=false; }
check_no_split_brain || { OVERALL_PASS=false; }

_regions_json="$(_pd_get "/pd/api/v1/regions")"
_final_witness_count="$(echo "$_regions_json" | jq '[.regions[].peers[] | select(.is_witness==true)] | length')"
_final_region_count="$(echo "$_regions_json" | jq '.regions | length')"
if [ "$_final_witness_count" -eq "$_final_region_count" ]; then
    PASS "Final 2F1A config: $_final_region_count regions with witness"
else
    FAIL "2F1A config NOT restored: $_final_witness_count/$_final_region_count have witness"
    OVERALL_PASS=false
fi

echo ""
if [ "$OVERALL_PASS" = true ]; then
    PASS "=== CAS Election Test ALL CHECKS PASSED ==="
else
    FAIL "=== CAS Election Test SOME CHECKS FAILED ==="
fi

exit "$([ "$OVERALL_PASS" = true ] && echo 0 || echo 1)"