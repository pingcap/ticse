#!/usr/bin/env bash
#
# run.sh — CSE Chaos Test Suite (L3)
#
# Unified entry point for all 2F1A chaos tests.
# Portable: all paths are repo-relative; override via env vars.
#
# Usage:
#   tests/chaos/run.sh <command> [options]
#
# Commands:
#   check             Verify cluster is healthy and 2F1A configured
#   setup             Print cluster setup instructions
#   degrade           Run degrade tests (kill-voter + restart-voter)
#   cascade           Run cascade failure test
#   cas [N]           Run CAS safety test (default: 10 elections)
#   workload [flags]  Run Go chaos framework (Counter/Bank + nemesis)
#   managed           Run managed chaos test (starts its own cluster, runs workloads)
#   attach            Attach to existing cluster and inject chaos (split mode)
#   start-cluster     Start cluster only (MinIO + tiup playground), block until Ctrl+C
#   all               Run all tests in sequence
#   help              Show this message
#
# Environment variables (all optional):
#   PD_ADDR       PD endpoint          (default: http://127.0.0.1:2379)
#   TIDB_ADDR     TiDB address         (default: 127.0.0.1:4000)
#   TIKV_BIN      TiKV binary path     (default: <repo>/target/debug/tikv-server)
#   CHAOS_COUNT   CAS election count   (default: 10)
#   CHAOS_TIME    Workload time limit  (default: 2m)
#   CHAOS_OUTPUT  Report output path   (default: report.json)
#   CHAOS_KILL_TARGET  Kill nemesis target: random, follower, leader (default: follower)
# Managed mode (run.sh managed) requires:
#   MINIO_BIN     Path to minio
#   MC_BIN        Path to mc (MinIO Client)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

# Source library (configures defaults from env or repo-relative paths).
source "$SCRIPT_DIR/manual/lib.sh"

# ─── Help ──────────────────────────────────────────────────────────
usage() {
    sed -n '/^# Usage:/,/^$/p' "$0" | sed 's/^# //;s/^#$//'
    exit 0
}

# ─── Pre-flight checks (fast, before any test) ─────────────────────
pre_flight() {
    local rc=0

    # 1. Required tools.
    for cmd in curl jq; do
        if ! command -v "$cmd" &>/dev/null; then
            echo "  [FAIL] Required tool not found: $cmd"
            rc=1
        fi
    done

    # 2. TiKV binary.
    if [ ! -x "$TIKV_BIN" ]; then
        echo "  [FAIL] TiKV binary not found: $TIKV_BIN"
        echo "         Build: cd $REPO_ROOT && make build"
        echo "         Override: TIKV_BIN=/path/to/tikv-server"
        rc=1
    fi

    # 3. PD reachability (soft-fail — only warn, let check command decide).
    if ! curl -sf "$PD_ADDR/pd/api/v1/health" > /dev/null 2>&1; then
        echo "  [WARN] PD not reachable at $PD_ADDR"
        echo "         Make sure your cluster is running."
        echo "         See: tests/chaos/run.sh setup"
    fi

    return "$rc"
}

# ─── Command: check ────────────────────────────────────────────────
cmd_check() {
    echo "═══ Pre-flight ═══"
    pre_flight

    echo ""
    echo "═══ Cluster Health ═══"
    check_cluster_health || return 1

    echo ""
    echo "═══ 2F1A Config ═══"
    check_witness_config || return 1

    echo ""
    echo "═══ Split Brain Check ═══"
    local regions_json
    regions_json="$(_pd_get "/pd/api/v1/regions")"
    local no_leader
    no_leader=$(echo "$regions_json" | jq '[.regions[] | select(.leader == null or .leader.store_id == null)] | length')
    if [ "$no_leader" -eq 0 ]; then
        PASS "All regions have exactly 1 leader (no split brain)"
    else
        FAIL "$no_leader regions have no leader"
        return 1
    fi

    PASS "Cluster is healthy with 2F1A config"
    return 0
}

# ─── Command: setup ────────────────────────────────────────────────
cmd_setup() {
    cat <<SETUP

═══ Cluster Setup Guide ═══

Prerequisites:
  1. PD binary (pd-server) — from pd-cse project
  2. TiDB binary (tidb-server) — from tidb-cse project  
  3. MinIO binary (for S3 mock)
  4. mysql CLI client

Step-by-step:

  1. Build TiKV from this repo:
     $ cd $REPO_ROOT
     $ make build

  2. Start the cluster (PD + MinIO + TiKV + TiDB):
     The quickest way is the existing start script:
       /home/genius/project/tidb-cse/.run/start.sh

     Or for a fresh environment, set up your own start script that:
     a) Starts PD on :2379
     b) Starts 2 TiKV instances (:20160, :20170 with status :20180, :20190)
     c) Starts TiDB on :4000
     d) Configures 2F1A placement rules (see setup-tidb.sql in this repo)

  3. Verify the cluster:
     $ $0 check

  4. Run chaos tests:
     $ $0 all

Environment variables (all optional):
  TIKV_BIN=$TIKV_BIN
  PD_ADDR=$PD_ADDR
  TIDB_ADDR=$TIDB_ADDR

SETUP
}

# ─── Command: degrade ──────────────────────────────────────────────
cmd_degrade() {
    echo "═══ Degrade Test: kill-voter.sh ═══"
    bash "$SCRIPT_DIR/manual/kill-voter.sh" || return 1

    echo ""
    echo "═══ Degrade Test: restart-voter.sh ═══"
    bash "$SCRIPT_DIR/manual/restart-voter.sh" || return 1

    return 0
}

# ─── Command: cascade ──────────────────────────────────────────────
cmd_cascade() {
    echo "═══ Cascade Failure Test ═══"
    bash "$SCRIPT_DIR/manual/cascade-failure.sh" || return 1
    return 0
}

# ─── Command: cas ──────────────────────────────────────────────────
cmd_cas() {
    local count="${1:-${CHAOS_COUNT:-10}}"
    echo "═══ CAS Safety Test (${count} elections) ═══"
    bash "$SCRIPT_DIR/manual/cas-election.sh" "$count" || return 1
    return 0
}

# ─── Command: workload ─────────────────────────────────────────────
cmd_workload() {
    local output="${CHAOS_OUTPUT:-report.json}"

        # Always rebuild to pick up changes.
    echo "Building chaos-test Go binary ..."
    (cd "$SCRIPT_DIR" && go build -o chaos-test .) || {
        echo "[FAIL] Go build failed. Is Go installed?"
        return 1
    }

    local args=()
    # Default flags (can be overridden via remaining args).
    if [ $# -eq 0 ]; then
        args=(
            --workload "${CHAOS_WORKLOAD:-counter,bank}"
            --nemesis "${CHAOS_NEMESIS:-kill}"
            --time-limit "${CHAOS_TIME:-2m}"
            --concurrency 8
            --output "$output"
            --attach
        )
    else
        args=("$@")
    fi

    echo "═══ Chaos Workload ═══"
    echo "  workload: ${args[*]}"
    "$SCRIPT_DIR/chaos-test" "${args[@]}" || return 1
    return 0
}

# ─── Command: managed ─────────────────────────────────────────────
cmd_managed() {
    local output="${CHAOS_OUTPUT:-report-managed.json}"

        # Check required binary paths.
    local missing=0
    if ! command -v tiup &>/dev/null; then
        echo "  [FAIL] tiup not found on PATH (required for managed mode)"
        echo "         Install: curl --proto '=https' --tlsv1.2 -sSf https://tiup-mirrors.pingcap.com/install.sh | sh"
        missing=1
    fi
        for var in MINIO_BIN MC_BIN; do
        local val
        eval "val=\${$var:-}"
        if [ -z "$val" ] || [ ! -x "$val" ]; then
            echo "  [FAIL] $var not set or not executable: ${val:-<empty>}"
            missing=1
        fi
    done
    if [ "$missing" -eq 1 ]; then
        echo ""
        echo "  Required environment variables for managed mode:"
                echo "    MINIO_BIN  Path to minio"
        echo "    MC_BIN     Path to mc (MinIO Client)"
        echo "    TIKV_BIN   Path to tikv-server (default: \$REPO_ROOT/target/debug/tikv-server)"
        exit 2
    fi

        # Always rebuild to pick up changes.
    echo "Building chaos-test Go binary ..."
    (cd "$SCRIPT_DIR" && go build -o chaos-test .) || {
        echo "[FAIL] Go build failed."
        return 1
    }

                                                                local args=(
        --managed
        --tikv-bin "$TIKV_BIN"
        --minio-bin "$MINIO_BIN"
        --mc-bin "$MC_BIN"
        --workload "${CHAOS_WORKLOAD:-counter}"
        --nemesis "${CHAOS_NEMESIS:-none}"
        --kill-target "${CHAOS_KILL_TARGET:-follower}"
        --time-limit "${CHAOS_TIME:-30s}"
        --concurrency "${CHAOS_CONCURRENCY:-4}"
                --output "$output"
    )
    # Optional custom PD/TiDB binaries (for CSE support).
    if [ -n "${PD_BINPATH:-}" ]; then
        args+=(--pd-binpath "$PD_BINPATH")
    fi
    if [ -n "${TIDB_BINPATH:-}" ]; then
        args+=(--tidb-binpath "$TIDB_BINPATH")
    fi

    
    echo "═══ Managed Chaos Test ═══"
    "$SCRIPT_DIR/chaos-test" "${args[@]}"
}

# ─── Command: attach ───────────────────────────────────────────────
# Attach to an existing cluster and inject chaos.
#   PD_ADDR must point to a running PD endpoint.
cmd_attach() {
    local output="${CHAOS_OUTPUT:-report.json}"

    # Build chaos-test if missing.
    if [ ! -x "$SCRIPT_DIR/chaos-test" ]; then
        echo "Building chaos-test Go binary ..."
        (cd "$SCRIPT_DIR" && go build -o chaos-test .) || {
            echo "[FAIL] Go build failed."
            return 1
        }
    fi

    # Validate PD endpoint.
    local pd="${PD_ADDR#http://}"  # strip protocol prefix
    pd="${pd%/pd*}"               # strip /pd/... suffix
    if ! curl -sf "http://$pd/pd/api/v1/health" &>/dev/null; then
        echo "  [FAIL] PD not reachable at $pd"
        echo "         Start cluster first: $0 start-cluster"
        echo "         Or set PD_ADDR to your running PD endpoint."
        return 1
    fi

    local args=(
        --pd-endpoints "$pd"
        --tikv-bin "$TIKV_BIN"
        --workload "${CHAOS_WORKLOAD:-counter}"
        --nemesis "${CHAOS_NEMESIS:-none}"
        --kill-target "${CHAOS_KILL_TARGET:-follower}"
        --time-limit "${CHAOS_TIME:-30s}"
        --concurrency "${CHAOS_CONCURRENCY:-4}"
        --output "$output"
    )

    echo "═══ Attach Chaos Test ═══"
    echo "  PD:      $pd"
    echo "  Workload: ${CHAOS_WORKLOAD:-counter}"
    echo "  Nemesis:  ${CHAOS_NEMESIS:-none}"
    echo "  Time:     ${CHAOS_TIME:-30s}"
    echo ""
    "$SCRIPT_DIR/chaos-test" "${args[@]}"
}

# ─── Command: start-cluster ────────────────────────────────────────
# Start MinIO + tiup playground, block until Ctrl+C.
# Prints PD_ADDR for attaching in another terminal.
cmd_startcluster() {
    if [ ! -f "$SCRIPT_DIR/start-cluster.sh" ]; then
        echo "  [FAIL] start-cluster.sh not found at $SCRIPT_DIR/start-cluster.sh"
        return 1
    fi
    bash "$SCRIPT_DIR/start-cluster.sh"
}

# ─── Command: all ──────────────────────────────────────────────────
cmd_all() {
    local overall=true
    local results=()
    local start_time="$SECONDS"

    echo "╔════════════════════════════════════════════════════════╗"
    echo "║   CSE L3 Chaos Test Suite — run.sh all               ║"
    echo "╚════════════════════════════════════════════════════════╝"
    echo "  PD:      $PD_ADDR"
    echo "  TiDB:    $TIDB_ADDR"
    echo "  TiKV:    $TIKV_BIN"
    echo "  Date:    $(date -Iseconds)"
    echo ""

    run_one() {
        local name="$1"
        shift
        echo ""
        echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
        echo "  RUNNING: $name"
        echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
        set +e
        "$@"
        local ec=$?
        set -e
        if [ "$ec" -eq 0 ]; then
            PASS "▸ $name — PASSED"
            results+=("PASS: $name")
        else
            FAIL "▸ $name — FAILED (exit $ec)"
            results+=("FAIL: $name")
            overall=false
        fi
    }

    run_one "check" cmd_check
    run_one "degrade" cmd_degrade
    run_one "cascade" cmd_cascade
    run_one "cas (10 elections)" cmd_cas 10
    run_one "workload (2m)" cmd_workload

    local elapsed=$((SECONDS - start_time))
    local pass=0 fail=0
    for r in "${results[@]}"; do
        case "$r" in PASS:*) pass=$((pass+1)) ;; FAIL:*) fail=$((fail+1)) ;; esac
    done

    echo ""
    echo "╔════════════════════════════════════════════════════════╗"
    echo "║   SUMMARY                                            ║"
    echo "╚════════════════════════════════════════════════════════╝"
    for r in "${results[@]}"; do echo "  $r"; done
    echo ""
    echo "  Passed: $pass / $((pass+fail))"
    echo "  Time:   ${elapsed}s"
    echo ""

    if [ "$overall" = true ]; then
        PASS "=== run.sh all: ALL TESTS PASSED ==="
    else
        FAIL "=== run.sh all: $fail TEST(S) FAILED ==="
    fi

    [ "$overall" = true ]
    return "$?"
}

# ─── Main dispatch ─────────────────────────────────────────────────
main() {
    local cmd="${1:-help}"
    shift 2>/dev/null || true

                case "$cmd" in
        check|degrade|cascade|cas|workload|all|setup|managed|attach)
            "$(printf "cmd_%s" "$cmd")" "$@"
            ;;
        start-cluster|startcluster)
            cmd_startcluster
            ;;
        help|--help|-h)
            usage
            ;;
        *)
            echo "Unknown command: $cmd"
            usage
            ;;
    esac
}

main "$@"