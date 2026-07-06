#!/usr/bin/env bash
#
# Common library for CSE chaos testing.
# Provides functions to inspect/manipulate a 2F1A cluster.
#
# All paths are repo-relative; override via environment variables.
#
# Usage: source lib.sh

set -euo pipefail

# ─── Repo-relative path discovery ──────────────────────────────────
SCRIPT_DIR_LIB="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR_LIB/../../.." && pwd)"

# ─── Cluster Configuration ──────────────────────────────────────────
PD_ADDR="${PD_ADDR:-http://127.0.0.1:2379}"
TIDB_ADDR="${TIDB_ADDR:-127.0.0.1:4000}"
TIKV_BIN="${TIKV_BIN:-$REPO_ROOT/target/debug/tikv-server}"

# ─── Cached state files ─────────────────────────────────────────────
_STORE_CACHE_FILE="/tmp/.cse-chaos-store-cache"

# ─── Cached state files ─────────────────────────────────────────────
_STORE_CACHE_FILE="/tmp/.cse-chaos-store-cache"

# ─── Color output helpers ───────────────────────────────────────────
PASS()  { echo -e "  \033[32mPASS\033[0m  $*"; }
FAIL()  { echo -e "  \033[31mFAIL\033[0m  $*"; }
INFO()  { echo -e "  \033[34mINFO\033[0m  $*"; }
WARN()  { echo -e "  \033[33mWARN\033[0m  $*"; }
STEP()  { echo -e "\n\033[1;36m=== $* ===\033[0m"; }

# ─── Helpers ────────────────────────────────────────────────────────

# _pd_get <path>   — GET a PD API endpoint; returns raw JSON.
_pd_get() {
    curl -sf "$PD_ADDR$1" 2>/dev/null
}

# _jq <json> <filter>  — safely run jq with -r.
_jq() {
    echo "$1" | jq -r "$2" 2>/dev/null
}

# _mysql <sql>  — run a single SQL statement via TiDB and return output.
_mysql() {
    echo "$1" | /usr/bin/mysql -h "${TIDB_ADDR%:*}" -P "${TIDB_ADDR##*:}" -u root -N 2>/dev/null
}

# ─── Store discovery ────────────────────────────────────────────────

# refresh_store_cache — discover stores from PD + /proc, write to cache file.
# Cache format: one line per store, tab-separated:
#   store_id\tpid\taddr\tconfig\tdata_dir\tlog_file\targs_after_binary
refresh_store_cache() {
    INFO "Refreshing store cache from PD ..."
    local stores_json
    stores_json="$(_pd_get "/pd/api/v1/stores")"
    local store_ids
    store_ids="$(_jq "$stores_json" '.stores[].store.id')"

    > "$_STORE_CACHE_FILE"
    for sid in $store_ids; do
        local addr
        addr="$(_jq "$stores_json" ".stores[] | select(.store.id==$sid) | .store.address")"

        # Find PID by matching address in /proc/*/cmdline
        local pid=""
        for p in /proc/[0-9]*/cmdline; do
            if grep -qa "$addr" "$p" 2>/dev/null; then
                pid="$(echo "$p" | cut -d/ -f3)"
                break
            fi
        done

        if [ -z "$pid" ]; then
            WARN "No running process found for store $sid ($addr)"
            continue
        fi

        # Read cmdline from /proc
        local cmdline
        cmdline="$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)"

        # Extract config / data-dir / log-file (handle both --flag=VALUE and --flag VALUE)
        local config="" data_dir="" log_file=""
        config="$(echo "$cmdline" | sed -n 's/.*--config[= ]\([^ ]*\).*/\1/p' | head -1)"
        data_dir="$(echo "$cmdline" | sed -n 's/.*--data-dir[= ]\([^ ]*\).*/\1/p' | head -1)"
        log_file="$(echo "$cmdline" | sed -n 's/.*--log-file[= ]\([^ ]*\).*/\1/p' | head -1)"

        # Strip binary path from cmdline to get args only
        local args_only
        args_only="$(echo "$cmdline" | sed 's|^[^ ]* *||')"

        # Use tab as delimiter (safer than pipe for cmdline content)
        echo -e "$sid\t$pid\t$addr\t$config\t$data_dir\t$log_file\t$args_only" >> "$_STORE_CACHE_FILE"
    done

    local count
    count="$(wc -l < "$_STORE_CACHE_FILE" | tr -d ' ')"
    INFO "Discovered $count store(s)"
}

# _store_field <store_id> <field_index> — extract field from cache tab-sep file
# 0=id, 1=pid, 2=addr, 3=config, 4=data_dir, 5=log_file, 6=args
_store_field() {
    local sid="$1"
    local idx="$2"
    awk -F'\t' -v sid="$sid" -v idx="$idx" '$1==sid {print $(idx+1)}' "$_STORE_CACHE_FILE" 2>/dev/null || true
}

# ─── Public API ─────────────────────────────────────────────────────

# get_store_pids — prints "store_id:pid" lines for all running stores.
get_store_pids() {
    awk -F'\t' '{print $1 ":" $2}' "$_STORE_CACHE_FILE" 2>/dev/null || true
}

# get_leader_store <region_id> — prints leader's store_id for the given region.
get_leader_store() {
    local region_id="$1"
    local region_json
    region_json="$(_pd_get "/pd/api/v1/region/id/$region_id")"
    _jq "$region_json" '.leader.store_id'
}

# wait_for_store_up <store_id> <timeout_sec>
# Polls PD until the store reports state_name == "Up".
wait_for_store_up() {
    local store_id="$1"
    local timeout="${2:-30}"
    local end=$((SECONDS + timeout))
    while [ $SECONDS -lt $end ]; do
        local state
        state="$(_pd_get "/pd/api/v1/stores" | \
            jq -r ".stores[] | select(.store.id==$store_id) | .store.state_name")"
        if [ "$state" = "Up" ]; then
            PASS "Store $store_id is Up"
            return 0
        fi
        sleep 1
    done
    FAIL "Store $store_id did not become Up within ${timeout}s (state=$state)"
    return 1
}

# wait_for_region_healthy <region_id> <timeout_sec>
# Waits until the region has a leader.
wait_for_region_healthy() {
    local region_id="$1"
    local timeout="${2:-30}"
    local end=$((SECONDS + timeout))
    while [ $SECONDS -lt $end ]; do
        local leader_json
        leader_json="$(_pd_get "/pd/api/v1/region/id/$region_id" 2>/dev/null || echo "")"
        local leader
        leader="$(echo "$leader_json" | jq -r '.leader.store_id // empty' 2>/dev/null)"
        if [ -n "$leader" ]; then
            PASS "Region $region_id has leader on store $leader"
            return 0
        fi
        sleep 1
    done
    FAIL "Region $region_id has no leader after ${timeout}s"
    return 1
}

# kill_store <store_id> — kill -9 the TiKV with given store_id.
kill_store() {
    local store_id="$1"
    local pid
    pid="$(_store_field "$store_id" 1)"
    if [ -z "$pid" ]; then
        FAIL "Cannot find PID for store $store_id (refresh cache?)"
        return 1
    fi
    if [ ! -d "/proc/$pid" ]; then
        WARN "Store $store_id (PID $pid) is not running"
        return 0
    fi
    INFO "Killing store $store_id (PID $pid) ..."
    kill -9 "$pid"
    local end=$((SECONDS + 10))
    while [ $SECONDS -lt $end ]; do
        if [ ! -d "/proc/$pid" ]; then
            PASS "Store $store_id (PID $pid) killed"
            return 0
        fi
        sleep 0.5
    done
    WARN "Store $store_id PID $pid still in /proc after kill -9"
    return 0
}

# restart_store <store_id> — restart TiKV using its original arguments.
restart_store() {
    local store_id="$1"

    local args
    args="$(_store_field "$store_id" 6)"
    if [ -z "$args" ]; then
        FAIL "No cached arguments for store $store_id"
        return 1
    fi

    INFO "Restarting store $store_id: $TIKV_BIN $args"
    nohup "$TIKV_BIN" $args > /dev/null 2>&1 &
    local new_pid=$!
    INFO "Started store $store_id with new PID $new_pid"

    # Update cache with new PID
    local line
    line="$(awk -F'\t' -v sid="$store_id" -v npid="$new_pid" 'BEGIN{OFS="\t"} $1==sid {$2=npid; print}' "$_STORE_CACHE_FILE")"
    # Rebuild cache file with updated line
    awk -F'\t' -v sid="$store_id" -v npid="$new_pid" -v repl="$line" 'BEGIN{OFS="\t"} $1==sid {print repl} $1!=sid {print}' "$_STORE_CACHE_FILE" > "${_STORE_CACHE_FILE}.tmp" && mv "${_STORE_CACHE_FILE}.tmp" "$_STORE_CACHE_FILE"
}

# check_cluster_health — verifies PD is healthy and all stores are Up.
check_cluster_health() {
    STEP "Cluster health check"
    # Check PD health
    local health_json
    health_json="$(_pd_get "/pd/api/v1/health")"
    local all_healthy
    all_healthy="$(_jq "$health_json" '[.[] | select(.health==false)] | length')"
    if [ "$all_healthy" != "0" ] && [ -n "$all_healthy" ]; then
        FAIL "Some PD members unhealthy"
        return 1
    fi
    PASS "PD is healthy"

    # Check stores
    local stores_json
    stores_json="$(_pd_get "/pd/api/v1/stores")"
    local count
    count="$(_jq "$stores_json" '.count')"
    local up_count
    up_count="$(_jq "$stores_json" '[.stores[] | select(.store.state_name=="Up")] | length')"
    if [ "$up_count" -lt "$count" ]; then
        FAIL "Only $up_count/$count stores are Up"
        return 1
    fi
    PASS "All $count stores are Up"
    return 0
}

# check_witness_config — verifies all regions have 2 voters + 1 witness.
check_witness_config() {
    STEP "2F1A witness config check"
    local regions_json
    regions_json="$(_pd_get "/pd/api/v1/regions" 2>/dev/null)"
    if [ -z "$regions_json" ]; then
        FAIL "Cannot fetch regions from PD"
        return 1
    fi

    local region_ids
    region_ids="$(_jq "$regions_json" '.regions[].id')"
    local total=0 good=0 bad_regions=""
    for rid in $region_ids; do
        total=$((total + 1))
        local rjson
        rjson="$(_pd_get "/pd/api/v1/region/id/$rid" 2>/dev/null || echo "")"
        local voters witnesses
        voters="$(echo "$rjson" | jq '[.peers[] | select(.is_witness != true and .store_id != null)] | length')"
        witnesses="$(echo "$rjson" | jq '[.peers[] | select(.is_witness == true)] | length')"
        if [ "$voters" -eq 2 ] && [ "$witnesses" -eq 1 ]; then
            good=$((good + 1))
        else
            bad_regions="$bad_regions $rid(v=$voters,w=$witnesses)"
        fi
    done

    if [ -z "$bad_regions" ]; then
        PASS "All $total regions have 2 voters + 1 witness"
        return 0
    else
        FAIL "$good/$total regions are 2F1A. Bad regions:$bad_regions"
        return 1
    fi
}

# Initialize: auto-refresh store cache on source (skip if PD unreachable)
if _pd_get "/pd/api/v1/health" > /dev/null 2>&1; then
    refresh_store_cache
fi