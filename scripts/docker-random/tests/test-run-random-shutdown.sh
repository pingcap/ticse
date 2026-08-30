#!/bin/bash

set -euo pipefail

CWD=$(dirname "$(realpath -s "$0")")
RUN_SCRIPT="$CWD/../run-random.sh"
TEST_IMAGE=${RANDOM_TEST_IMAGE:-amazonlinux:2023.5.20241001.1}
TMP=$(mktemp -d)
CONTAINER_PREFIX="docker-random-shutdown-test-$$"

cleanup() {
    docker rm -f "$CONTAINER_PREFIX-term" "$CONTAINER_PREFIX-int" \
        "$CONTAINER_PREFIX-force" "$CONTAINER_PREFIX-launch" \
        "$CONTAINER_PREFIX-normal" "$CONTAINER_PREFIX-stuck" \
        >/dev/null 2>&1 || true
    rm -rf "$TMP"
}
trap cleanup EXIT

fail() {
    echo "$1" >&2
    exit 1
}

run_signal_test() {
    local signal=$1
    local expected_exit=$2
    local suffix=$3
    local container="$CONTAINER_PREFIX-$suffix"
    local workdir="$TMP/$suffix"
    local exit_code

    mkdir -p "$workdir/tmp"
    cat >"$workdir/random-bin" <<'EOF'
#!/bin/bash
child_term() {
    printf 'TERM\n' >>/random/events
    sleep 1
    printf 'DONE\n' >>/random/events
    exit 0
}
child_int() {
    printf 'INT\n' >>/random/events
    sleep 1
    printf 'DONE\n' >>/random/events
    exit 0
}
(
    trap child_term TERM
    trap child_int INT
    while true; do
        sleep 1
    done
) &
trap 'exit 0' TERM
trap 'exit 0' INT
printf 'START\n' >>/random/events
while true; do
    sleep 1
done
EOF
    chmod +x "$workdir/random-bin"

    docker run --name "$container" --user "$(id -u):$(id -g)" -d \
        -v "$RUN_SCRIPT:/run-random.sh:ro" \
        -v "$workdir:/random" \
        -v "$workdir/tmp:/random-tmp" \
        "$TEST_IMAGE" \
        /bin/bash /run-random.sh 0 all --log-path /random >/dev/null

    for _ in $(seq 1 50); do
        if grep -q START "$workdir/events" 2>/dev/null; then
            break
        fi
        sleep 0.1
    done
    grep -q START "$workdir/events" || fail "$signal workload did not start"

    if [ "$signal" = TERM ]; then
        docker stop --timeout 5 "$container" >/dev/null
    else
        docker kill --signal "$signal" "$container" >/dev/null
        docker wait "$container" >/dev/null
    fi

    exit_code=$(docker inspect --format '{{.State.ExitCode}}' "$container")
    [ "$exit_code" -eq "$expected_exit" ] || fail "$signal exited with $exit_code"
    grep -qx "$signal" "$workdir/events" || fail "$signal was not forwarded"
    grep -qx DONE "$workdir/events" || fail "$signal cleanup did not finish before PID 1 exited"
    docker rm "$container" >/dev/null
}

run_normal_completion_test() {
    local container="$CONTAINER_PREFIX-normal"
    local workdir="$TMP/normal"

    mkdir -p "$workdir/tmp"
    cat >"$workdir/random-bin" <<'EOF'
#!/bin/bash
if [ "$TEST_ID" = "000001" ]; then
    sleep 300 &
    printf '%s\n' "$!" >/random/lingering-pid
    printf 'TEST SUCCEED\n'
    exit 0
fi
if kill -0 "$(cat /random/lingering-pid)" 2>/dev/null; then
    printf 'LEAKED\n' >>/random/events
else
    printf 'CLEANED\n' >>/random/events
fi
trap 'exit 0' TERM INT
while true; do
    sleep 1
done
EOF
    chmod +x "$workdir/random-bin"

    docker run --name "$container" --user "$(id -u):$(id -g)" -d \
        -v "$RUN_SCRIPT:/run-random.sh:ro" \
        -v "$workdir:/random" \
        -v "$workdir/tmp:/random-tmp" \
        "$TEST_IMAGE" \
        /bin/bash /run-random.sh 0 all --log-path /random >/dev/null

    for _ in $(seq 1 100); do
        if grep -Eq 'CLEANED|LEAKED' "$workdir/events" 2>/dev/null; then
            break
        fi
        sleep 0.1
    done
    grep -qx CLEANED "$workdir/events" 2>/dev/null ||
        fail "normal completion left a process-group descendant running"

    docker stop "$container" >/dev/null
    docker rm "$container" >/dev/null
}

run_normal_surviving_group_test() {
    local container="$CONTAINER_PREFIX-stuck"
    local workdir="$TMP/stuck"
    local exit_code

    mkdir -p "$workdir/tmp"
    cat >"$workdir/random-bin" <<'EOF'
#!/bin/bash
printf '%s\n' "$TEST_ID" >>/random/iterations
printf 'TEST SUCCEED\n'
EOF
    cat >"$workdir/bash-env" <<'EOF'
kill() {
    if [ "$#" -eq 3 ] && [ "$1" = "-0" ] && [ "$2" = "--" ] && [[ "$3" = -* ]]; then
        return 0
    fi
    builtin kill "$@"
}
EOF
    chmod +x "$workdir/random-bin"

    docker run --name "$container" --user "$(id -u):$(id -g)" -d \
        --env BASH_ENV=/random/bash-env \
        --env DOCKER_STOP_TIMEOUT=3 \
        -v "$RUN_SCRIPT:/run-random.sh:ro" \
        -v "$workdir:/random" \
        -v "$workdir/tmp:/random-tmp" \
        "$TEST_IMAGE" \
        /bin/bash /run-random.sh 0 all --log-path /random >/dev/null

    timeout 5s docker wait "$container" >/dev/null ||
        fail "normal cleanup did not stop after its process group survived SIGKILL"
    exit_code=$(docker inspect --format '{{.State.ExitCode}}' "$container")
    [ "$exit_code" -eq 1 ] || fail "surviving process group exited with $exit_code"
    docker logs "$container" >"$workdir/container.log" 2>&1
    grep -Eq 'process group [0-9]+ survived SIGKILL' "$workdir/container.log" ||
        fail "surviving process-group diagnostic did not include its PGID"
    [ "$(wc -l <"$workdir/iterations")" -eq 1 ] ||
        fail "another iteration started after process-group cleanup failed"
    docker rm "$container" >/dev/null
}

run_forced_escalation_test() {
    local container="$CONTAINER_PREFIX-force"
    local workdir="$TMP/force"
    local exit_code

    mkdir -p "$workdir/tmp"
    cat >"$workdir/random-bin" <<'EOF'
#!/bin/bash
trap '' TERM INT
printf 'START\n' >>/random/events
while true; do
    sleep 1
done
EOF
    chmod +x "$workdir/random-bin"

    docker run --name "$container" --user "$(id -u):$(id -g)" -d \
        --stop-timeout 5 \
        --env DOCKER_STOP_TIMEOUT=5 \
        -v "$RUN_SCRIPT:/run-random.sh:ro" \
        -v "$workdir:/random" \
        -v "$workdir/tmp:/random-tmp" \
        "$TEST_IMAGE" \
        /bin/bash /run-random.sh 0 all --log-path /random >/dev/null

    for _ in $(seq 1 50); do
        if grep -q START "$workdir/events" 2>/dev/null; then
            break
        fi
        sleep 0.1
    done
    grep -q START "$workdir/events" || fail "forced-escalation workload did not start"

    docker stop "$container" >/dev/null
    exit_code=$(docker inspect --format '{{.State.ExitCode}}' "$container")
    [ "$exit_code" -eq 143 ] ||
        fail "forced escalation exited with $exit_code instead of completing before Docker's deadline"
    docker rm "$container" >/dev/null
}

run_launch_signal_test() {
    local container="$CONTAINER_PREFIX-launch"
    local workdir="$TMP/launch"
    local exit_code

    mkdir -p "$workdir/tmp"
    cat >"$workdir/random-bin" <<'EOF'
#!/bin/bash
trap 'printf "TERM\n" >>/random/events; exit 0' TERM
printf 'READY\n' >>/random/events
while true; do
    sleep 1
done
EOF
    cat >"$workdir/bash-env" <<'EOF'
trap '
    if [ "$BASH_COMMAND" = "TEST_PID=\$!" ]; then
        trap - DEBUG
        while ! grep -q READY /random/events 2>/dev/null; do
            sleep 0.01
        done
        kill -TERM "$$"
    fi
' DEBUG
EOF
    chmod +x "$workdir/random-bin"

    docker run --name "$container" --user "$(id -u):$(id -g)" -d \
        --env BASH_ENV=/random/bash-env \
        -v "$RUN_SCRIPT:/run-random.sh:ro" \
        -v "$workdir:/random" \
        -v "$workdir/tmp:/random-tmp" \
        "$TEST_IMAGE" \
        /bin/bash /run-random.sh 0 all --log-path /random >/dev/null

    timeout 10s docker wait "$container" >/dev/null ||
        fail "launch-time TERM did not stop the container"
    exit_code=$(docker inspect --format '{{.State.ExitCode}}' "$container")
    [ "$exit_code" -eq 143 ] || fail "launch-time TERM exited with $exit_code"
    grep -qx TERM "$workdir/events" ||
        fail "TERM arriving before TEST_PID publication was not forwarded"
    docker rm "$container" >/dev/null
}

run_signal_test TERM 143 term
run_signal_test INT 130 int
run_normal_completion_test
run_normal_surviving_group_test
run_launch_signal_test
run_forced_escalation_test
