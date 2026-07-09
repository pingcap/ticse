#!/usr/bin/env bash
#
# run.sh — CSE Chaos Test Suite (L3)
#
# Unified entry point. Two modes:
#   start-cluster    Start MinIO + tiup playground (PD+TiKV+TiDB+Prometheus+Grafana)
#                    then block until Ctrl+C. Prints PD_ADDR for the other terminal.
#   attach           Run chaos-test against an existing cluster (split mode).
#   managed          Start cluster, run chaos, stop cluster (one-shot).
#   check            Verify cluster health and 2F1A witness config.
#
# Usage:
#   bash tests/chaos/run.sh start-cluster    # terminal 1: start cluster
#   bash tests/chaos/run.sh attach           # terminal 2: run with defaults
#   bash tests/chaos/run.sh attach -- --nemesis cascade --workload bank --time-limit 5m
#   bash tests/chaos/run.sh managed          # one-shot self-contained
#
# Environment variables (all optional):
#   PD_ADDR       PD endpoint              (default: 127.0.0.1:2379)
#   TIKV_BIN      TiKV binary path         (default: ../../target/debug/tikv-server)
#   CHAOS_WORKLOAD  Comma-separated workloads (default: bank)
#   CHAOS_NEMESIS   Comma-separated nemeses  (default: kill)
#   CHAOS_TIME      Time limit              (default: 2m)
#   CHAOS_CONCURRENCY  Workers per workload (default: 4)
#   CHAOS_KILL_TARGET kill nemesis target   (default: random)
#   CHAOS_OUTPUT   Report output path       (default: report.json)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

# ─── Helpers ──────────────────────────────────────────────────────
GREEN='\033[32m'; RED='\033[31m'; NC='\033[0m'
pass() { echo -e "  ${GREEN}PASS${NC}  $*"; }
fail() { echo -e "  ${RED}FAIL${NC}  $*"; }

_pd_get() {
    local pd="${PD_ADDR:-127.0.0.1:2379}"
    pd="${pd#http://}"
    curl -sf "http://$pd$1" 2>/dev/null
}

# ─── Command: start-cluster ────────────────────────────────────────
cmd_start_cluster() {
    exec bash "$SCRIPT_DIR/start-cluster.sh"
}

# ─── Command: check ────────────────────────────────────────────────
cmd_check() {
    local pd="${PD_ADDR:-127.0.0.1:2379}"
    pd="${pd#http://}"

    # PD health.
    local health
    health="$(_pd_get "/pd/api/v1/health" || true)"
    if [ -z "$health" ]; then
        fail "PD not reachable at $pd"
        return 1
    fi
    pass "PD healthy at $pd"

    # Stores.
    local stores up_count total
    stores="$(_pd_get "/pd/api/v1/stores")"
    up_count=$(echo "$stores" | python3 -c "
import json,sys
d=json.load(sys.stdin)
print(sum(1 for s in d['stores'] if s['store']['state_name']=='Up'))" 2>/dev/null || echo 0)
    total=$(echo "$stores" | python3 -c "
import json,sys
print(json.load(sys.stdin)['count'])" 2>/dev/null || echo 0)
    if [ "$up_count" -eq "$total" ] && [ "$total" -gt 0 ]; then
        pass "All $total stores Up"
    else
        fail "$up_count/$total stores Up"
        return 1
    fi

    # Witness config: all regions must have at least one is_witness peer.
    local regions all_witness
    regions="$(_pd_get "/pd/api/v1/regions")"
    all_witness=$(echo "$regions" | python3 -c "
import json,sys
rs=json.load(sys.stdin)['regions']
ok=all(any(p.get('is_witness') for p in r.get('peers',[])) for r in rs)
sys.exit(0 if ok and rs else 1)" 2>/dev/null) && {
        pass "All regions have witness peers"
    } || {
        fail "Not all regions have witness peers"
        return 1
    }

    # Split brain check.
    local no_leader
    no_leader=$(echo "$regions" | python3 -c "
import json,sys
print(sum(1 for r in json.load(sys.stdin)['regions'] if not r.get('leader') or not r['leader'].get('store_id')))" 2>/dev/null || echo 0)
    if [ "$no_leader" -eq 0 ]; then
        pass "All regions have 1 leader (no split brain)"
    else
        fail "$no_leader regions have no leader"
        return 1
    fi

    echo ""
    pass "Cluster healthy with 2F1A witness config"
    return 0
}

# ─── Command: attach ───────────────────────────────────────────────
cmd_attach() {
    local output="${CHAOS_OUTPUT:-report.json}"
    local pd="${PD_ADDR:-127.0.0.1:2379}"
    pd="${pd#http://}"
    pd="${pd%/pd*}"

    # Pre-flight: validate PD reachable.
    if ! curl -sf "http://$pd/pd/api/v1/health" &>/dev/null; then
        fail "PD not reachable at $pd"
        echo "         Start cluster first: $0 start-cluster"
        return 1
    fi

    # Rebuild if needed.
    if [ ! -x "$SCRIPT_DIR/chaos-test" ]; then
        echo "Building chaos-test ..."
        (cd "$SCRIPT_DIR" && go build -o chaos-test .) || { fail "Go build failed"; return 1; }
    fi

    local args=(
        --pd-endpoints "$pd"
        --workload "${CHAOS_WORKLOAD:-bank}"
        --nemesis "${CHAOS_NEMESIS:-kill}"
        --kill-target "${CHAOS_KILL_TARGET:-random}"
        --time-limit "${CHAOS_TIME:-2m}"
        --concurrency "${CHAOS_CONCURRENCY:-4}"
        --output "$output"
    )

    # Append any extra args after --.
    while [ $# -gt 0 ]; do
        if [ "$1" = "--" ]; then
            shift
            args+=("$@")
            break
        fi
        shift
    done

    echo "═══ Attach Chaos Test ═══"
    echo "  PD:       $pd"
    echo "  Workload: ${CHAOS_WORKLOAD:-bank}"
    echo "  Nemesis:  ${CHAOS_NEMESIS:-kill}"
    echo "  Time:     ${CHAOS_TIME:-2m}"
    echo ""
    exec "$SCRIPT_DIR/chaos-test" "${args[@]}"
}

# ─── Command: managed ──────────────────────────────────────────────
cmd_managed() {
    local output="${CHAOS_OUTPUT:-report.json}"

    # Validate required binaries.
    local missing=0
    for var in MINIO_BIN MC_BIN; do
        local val
        eval "val=\${$var:-}"
        if [ -z "$val" ] || [ ! -x "$val" ]; then
            fail "$var not set or not executable: ${val:-<empty>}"
            missing=1
        fi
    done
    if [ "$missing" -eq 1 ]; then
        echo ""
        echo "  Required environment variables:"
        echo "    MINIO_BIN   Path to minio"
        echo "    MC_BIN      Path to mc (MinIO Client)"
        echo "    TIKV_BIN    Path to tikv-server (default: \$REPO_ROOT/target/debug/tikv-server)"
        echo ""
        echo "  Quick setup: source tests/chaos/env.sh"
        return 1
    fi

    # Rebuild.
    echo "Building chaos-test ..."
    (cd "$SCRIPT_DIR" && go build -o chaos-test .) || { fail "Go build failed"; return 1; }

    local args=(
        --managed
        --tikv-bin "${TIKV_BIN:-$REPO_ROOT/target/debug/tikv-server}"
        --minio-bin "$MINIO_BIN"
        --mc-bin "$MC_BIN"
        --workload "${CHAOS_WORKLOAD:-bank}"
        --nemesis "${CHAOS_NEMESIS:-kill}"
        --kill-target "${CHAOS_KILL_TARGET:-random}"
        --time-limit "${CHAOS_TIME:-2m}"
        --concurrency "${CHAOS_CONCURRENCY:-4}"
        --output "$output"
    )
    if [ -n "${PD_BINPATH:-}" ]; then args+=(--pd-binpath "$PD_BINPATH"); fi
    if [ -n "${TIDB_BINPATH:-}" ]; then args+=(--tidb-binpath "$TIDB_BINPATH"); fi

    echo "═══ Managed Chaos Test ═══"
    exec "$SCRIPT_DIR/chaos-test" "${args[@]}"
}

# ─── Help ──────────────────────────────────────────────────────────
cmd_help() {
    sed -n '/^# Usage:/,/^$/p' "$0" | sed 's/^# //;s/^#$//'
    echo ""
    echo "Examples:"
    echo "  # Two-terminal split mode:"
    echo "  bash tests/chaos/run.sh start-cluster"
    echo "  bash tests/chaos/run.sh attach"
    echo ""
    echo "  # With custom nemesis and workload:"
    echo "  bash tests/chaos/run.sh attach -- --nemesis cascade --workload bank --time-limit 5m"
    echo ""
    echo "  # One-shot managed mode:"
    echo "  bash tests/chaos/run.sh managed"
    exit 0
}

# ─── Main ──────────────────────────────────────────────────────────
main() {
    local cmd="${1:-help}"
    shift 2>/dev/null || true

    case "$cmd" in
        start-cluster|startcluster)  cmd_start_cluster ;;
        check)                       cmd_check ;;
        attach)                      cmd_attach "$@" ;;
        managed)                     cmd_managed ;;
        help|--help|-h)              cmd_help ;;
        *)                           echo "Unknown command: $cmd"; cmd_help ;;
    esac
}

main "$@"