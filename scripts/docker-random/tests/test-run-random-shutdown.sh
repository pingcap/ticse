#!/bin/bash

set -euo pipefail

CWD=$(dirname "$(realpath -s "$0")")
RUN_SCRIPT="$CWD/../run-random.sh"
TEST_IMAGE=${RANDOM_TEST_IMAGE:-amazonlinux:2023.5.20241001.1}
TMP=$(mktemp -d)
CONTAINER_PREFIX="docker-random-shutdown-test-$$"

cleanup() {
    docker rm -f "$CONTAINER_PREFIX-term" "$CONTAINER_PREFIX-int" >/dev/null 2>&1 || true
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

run_signal_test TERM 143 term
run_signal_test INT 130 int
