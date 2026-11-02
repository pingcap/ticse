#!/bin/sh
# Copyright 2026 PingCAP, Inc.
# Keep the service out of PID 1 so namespace-local SIGSTOP can take effect.
set -u
child=
runtime_dir=
cleanup_config() {
    if test -n "$runtime_dir"; then
        rm -f "$runtime_dir/tikv.toml" "$runtime_dir/start.sh"
        rmdir "$runtime_dir" 2>/dev/null || :
    fi
}
trap cleanup_config 0

# Operator ConfigMaps are read-only. Keep all original flags while giving
# online updates a private writable copy, removed after the service exits.
if test "${1:-}" = --writable-tikv-config; then
    shift
    if test "$#" -ne 3 || test "$2" != /bin/sh; then
        echo 'invalid writable-config startup arguments' >&2
        exit 2
    fi
    config_source=$1
    startup_source=$3
    runtime_dir=$(mktemp -d /tmp/witness-e2e-config.XXXXXX) || exit 1
    if ! (
        set -e
        cp "$config_source" "$runtime_dir/tikv.toml"
        chmod 600 "$runtime_dir/tikv.toml"
        awk -v source="--config=$config_source" -v target="--config=$runtime_dir/tikv.toml" '
            {
                at = index($0, source)
                if (at) {
                    count++
                    rest = substr($0, at + length(source))
                    if (index(rest, source)) count++
                    $0 = substr($0, 1, at - 1) target rest
                }
                print
            }
            END { if (count != 1) exit 1 }
        ' "$startup_source" > "$runtime_dir/start.sh"
        chmod 700 "$runtime_dir/start.sh"
    ); then
        echo 'cannot prepare one writable TiKV configuration' >&2
        exit 1
    fi
    set -- /bin/sh "$runtime_dir/start.sh"
fi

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
