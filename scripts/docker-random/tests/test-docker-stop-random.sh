#!/bin/bash

set -euo pipefail

CWD=$(dirname "$(realpath -s "$0")")
STOP_SCRIPT="$CWD/../docker-stop-random.sh"
TMP=$(mktemp -d)

cleanup() {
    rm -rf "$TMP"
}
trap cleanup EXIT

fail() {
    echo "$1" >&2
    exit 1
}

mkdir -p "$TMP/bin"
cat >"$TMP/bin/docker" <<'EOF'
#!/bin/bash
set -u
command=$1
shift
printf '%s %s\n' "$command" "$*" >>"$MOCK_LOG"
case "$command" in
ps)
    [ "$*" = '-aq --filter name=^random-shutdown-test-' ] || exit 3
    for container in $MOCK_CONTAINERS; do
        printf '%s\n' "$container"
    done
    ;;
stop)
    case "$1" in
    delayed | stuck | waitfail)
        exit 1
        ;;
    esac
    ;;
wait)
    case "$1" in
    delayed)
        printf '137\n'
        ;;
    waitfail)
        exit 42
        ;;
    *)
        exit 1
        ;;
    esac
    ;;
rm)
    if [ "$1" = "rmfail" ]; then
        exit 1
    fi
    ;;
*)
    exit 2
    ;;
esac
EOF
cat >"$TMP/bin/timeout" <<'EOF'
#!/bin/bash
[ "$1" = '30s' ] || exit 3
printf 'timeout %s\n' "$*" >>"$MOCK_LOG"
shift
if [ "${!#}" = "stuck" ]; then
    exit 124
fi
exec "$@"
EOF
chmod +x "$TMP/bin/docker" "$TMP/bin/timeout"

run_stop() {
    local containers=$1
    local name=$2

    PATH="$TMP/bin:$PATH" \
        MOCK_CONTAINERS="$containers" \
        MOCK_LOG="$TMP/$name.log" \
        "$STOP_SCRIPT" --test shutdown-test >"$TMP/$name.out" 2>"$TMP/$name.err"
}

run_stop "ok1 ok2" immediate || fail "parallel cleanup should succeed"
grep -qx 'rm ok1' "$TMP/immediate.log" || fail "ok1 was not removed"
grep -qx 'rm ok2' "$TMP/immediate.log" || fail "ok2 was not removed"

run_stop delayed delayed || fail "delayed exit should be removed"
grep -qx 'wait delayed' "$TMP/delayed.log" || fail "delayed exit was not awaited"
grep -qx 'rm delayed' "$TMP/delayed.log" || fail "delayed exit was not removed"

if run_stop "ok1 stuck" stuck; then
    fail "stuck cleanup should fail"
fi
grep -qx 'rm ok1' "$TMP/stuck.log" || fail "healthy peer was not removed"
if grep -qx 'rm stuck' "$TMP/stuck.log"; then
    fail "running container must not be removed"
fi

if run_stop waitfail waitfail; then
    fail "docker wait failure should fail cleanup"
fi
grep -q 'docker wait failed for waitfail with status 42' "$TMP/waitfail.err" || fail "docker wait status was not reported"

if run_stop rmfail rmfail; then
    fail "docker rm failure should fail cleanup"
fi
