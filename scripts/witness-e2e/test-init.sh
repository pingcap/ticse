#!/bin/sh
# Copyright 2026 PingCAP, Inc.
# Keep the service out of PID 1 so namespace-local SIGSTOP can take effect.
set -u
child=
forward() {
    if test -n "$child"; then
        kill -"$1" "$child" 2>/dev/null || :
    fi
}
trap 'forward TERM' TERM
trap 'forward INT' INT
"$@" &
child=$!
while true; do
    wait "$child"
    status=$?
    # A trap can interrupt wait before the child has finished shutting down.
    if ! kill -0 "$child" 2>/dev/null; then
        exit "$status"
    fi
done
