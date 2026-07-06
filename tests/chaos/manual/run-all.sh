#!/usr/bin/env bash
#
# run-all.sh — Run all chaos scripts in sequence.
#
# Steps:
#   1. kill-voter.sh
#   2. restart-voter.sh
#   3. partition.sh
#   4. cascade-failure.sh
#
# Each script is verified to PASS before moving to the next.
# A summary is printed at the end.
#
# Usage: bash tests/chaos/manual/run-all.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

RESULTS=()
START_TIME="$SECONDS"

echo ""
echo "╔══════════════════════════════════════════════════════════════╗"
echo "║        CSE Chaos Manual Test Suite — run-all                ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo "Cluster:"
echo "  PD:    $PD_ADDR"
echo "  TiDB:  $TIDB_ADDR"
echo "  Date:  $(date -Iseconds)"
echo ""

# ─────────────────────────────────────────────────────────────────────
run_test() {
    local name="$1"
    local script="$2"
    echo ""
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "  RUNNING: $name"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo ""

    set +e
    bash "$script"
    local ec=$?
    set -e

    echo ""
    if [ $ec -eq 0 ]; then
        PASS "▸ $name — PASSED (exit $ec)"
        RESULTS+=("PASS: $name")
    else
        FAIL "▸ $name — FAILED (exit $ec)"
        RESULTS+=("FAIL: $name")
    fi
}

# ─────────────────────────────────────────────────────────────────────
# 1) kill-voter.sh
run_test "kill-voter.sh" "$SCRIPT_DIR/kill-voter.sh"

# ─────────────────────────────────────────────────────────────────────
# 2) restart-voter.sh
run_test "restart-voter.sh" "$SCRIPT_DIR/restart-voter.sh"

# ─────────────────────────────────────────────────────────────────────
# 3) partition.sh
run_test "partition.sh" "$SCRIPT_DIR/partition.sh"

# ─────────────────────────────────────────────────────────────────────
# 4) cascade-failure.sh
run_test "cascade-failure.sh" "$SCRIPT_DIR/cascade-failure.sh"

# ─────────────────────────────────────────────────────────────────────
ELAPSED=$((SECONDS - START_TIME))
PASS_COUNT=0
FAIL_COUNT=0
for r in "${RESULTS[@]}"; do
    case "$r" in
        PASS:*) PASS_COUNT=$((PASS_COUNT + 1)) ;;
        FAIL:*) FAIL_COUNT=$((FAIL_COUNT + 1)) ;;
    esac
done

echo ""
echo "╔══════════════════════════════════════════════════════════════╗"
echo "║                    SUMMARY                                  ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo ""
for r in "${RESULTS[@]}"; do
    echo "  $r"
done
echo ""
echo "  Passed: $PASS_COUNT / $((PASS_COUNT + FAIL_COUNT))"
echo "  Time:   ${ELAPSED}s"
echo ""

if [ "$FAIL_COUNT" -eq 0 ]; then
    PASS "=== run-all.sh ALL TESTS PASSED ==="
    exit 0
else
    FAIL "=== run-all.sh $FAIL_COUNT TEST(S) FAILED ==="
    exit 1
fi