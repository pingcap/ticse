#!/bin/bash

# Unit tests for the TERM/INT handler of run-random.sh.
#
# The handler is extracted from the production script so these tests always
# exercise the real shutdown logic. They run the handler in the state the
# container can hit between the workload leader exiting and TEST_PID being
# cleared: the direct child is already reaped while same-group descendants
# may still be alive. That window is too narrow to reproduce through real
# Docker deterministically, so it is modeled here directly.

set -euo pipefail

CWD=$(dirname "$(realpath -s "$0")")
RUN_SCRIPT="$CWD/../run-random.sh"
TMP=$(mktemp -d)

declare -a GROUP_PIDS=()

cleanup() {
    local pid
    for pid in "${GROUP_PIDS[@]}"; do
        kill -KILL -- "-$pid" 2>/dev/null || true
    done
    rm -rf "$TMP"
}
trap cleanup EXIT

fail() {
    echo "$1" >&2
    exit 1
}

HANDLER_FILE="$TMP/terminate-handler.sh"
sed -n '/^terminate()/,/^}/p' "$RUN_SCRIPT" >"$HANDLER_FILE"
grep -q '^terminate()' "$HANDLER_FILE" || fail "terminate() not found in run-random.sh"
bash -n "$HANDLER_FILE" || fail "extracted handler is not valid bash"

# Runs the real handler in a subshell against the given TEST_PID and returns
# the exit code the container would exit with.
run_handler() {
    local signal=$1
    local exit_code=$2
    local test_pid=$3

    (
        SHUTDOWN_GRACE_PERIOD=10
        TEST_PID="$test_pid"
        # shellcheck source=/dev/null
        source "$HANDLER_FILE"
        terminate "$signal" "$exit_code"
    )
}

cat >"$TMP/lingering-leader.sh" <<'EOF'
#!/bin/bash
# Spawns a same-group descendant that runs delayed cleanup on TERM, then the
# leader exits so the harness can reap it while the descendant is still alive.
bash -c '
    child_term() {
        printf "TERM\n" >>"$EVENTS"
        sleep 1
        printf "DONE\n" >>"$EVENTS"
        exit 0
    }
    trap child_term TERM
    printf "READY\n" >>"$EVENTS"
    while true; do
        sleep 1
    done
' &
exit 0
EOF

test_reaped_leader_still_signals_group() {
    local events="$TMP/reaped-leader-events"
    local leader_pid
    local status

    # Job control gives the leader an owned process group, like run-random.sh.
    set -m
    EVENTS="$events" bash "$TMP/lingering-leader.sh" &
    leader_pid=$!
    set +m
    GROUP_PIDS+=("$leader_pid")

    # Reap the leader exactly like the run-random.sh main loop does, while its
    # same-group descendant keeps running.
    wait "$leader_pid"

    for _ in $(seq 1 50); do
        if grep -qx READY "$events" 2>/dev/null; then
            break
        fi
        sleep 0.1
    done
    grep -qx READY "$events" 2>/dev/null || fail "descendant did not start"

    status=0
    run_handler TERM 143 "$leader_pid" || status=$?
    [ "$status" -eq 143 ] || fail "reaped-leader shutdown exited with $status"
    grep -qx TERM "$events" 2>/dev/null ||
        fail "TERM was not forwarded to the owned group after the leader exited"
    grep -qx DONE "$events" 2>/dev/null ||
        fail "descendant cleanup did not finish before shutdown returned"
}

test_dead_group_exits_without_grace_wait() {
    local dead_pid
    local status=0
    local started elapsed

    set -m
    bash -c 'exit 0' &
    dead_pid=$!
    set +m
    wait "$dead_pid"

    started=$SECONDS
    run_handler TERM 143 "$dead_pid" || status=$?
    elapsed=$((SECONDS - started))
    [ "$status" -eq 143 ] || fail "dead-group shutdown exited with $status"
    [ "$elapsed" -lt 10 ] ||
        fail "dead-group shutdown took ${elapsed}s; the liveness gate must fail fast"
}

test_reaped_leader_still_signals_group
test_dead_group_exits_without_grace_wait
