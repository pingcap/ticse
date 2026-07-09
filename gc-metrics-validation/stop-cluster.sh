#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CLUSTER_ENV="${CLUSTER_ENV:-${SCRIPT_DIR}/output/cluster.env}"

die() {
    echo "Error: $*" >&2
    exit 1
}

read_cluster_env() {
    [[ -f "${CLUSTER_ENV}" ]] || die "cluster env not found: ${CLUSTER_ENV}"
    # shellcheck disable=SC1090
    source "${CLUSTER_ENV}"
}

is_pid_alive() {
    local pid="$1"

    [[ -n "${pid}" ]] && kill -0 "${pid}" >/dev/null 2>&1
}

term_pid() {
    local name="$1"
    local pid="$2"

    if is_pid_alive "${pid}"; then
        echo "Stopping ${name} (${pid})"
        kill -TERM "${pid}" >/dev/null 2>&1 || true
    fi
}

kill_pid() {
    local name="$1"
    local pid="$2"

    if is_pid_alive "${pid}"; then
        echo "Killing ${name} (${pid})"
        kill -KILL "${pid}" >/dev/null 2>&1 || true
    fi
}

main() {
    local required_vars=(
        TIDB_KEYSPACE2_PID
        TIDB_KEYSPACE1_PID
        TIKV_PID
        PD_PID
    )
    local var
    local alive

    read_cluster_env

    for var in "${required_vars[@]}"; do
        [[ -n "${!var:-}" ]] || die "${var} is missing from ${CLUSTER_ENV}"
    done

    term_pid "TiDB keyspace2" "${TIDB_KEYSPACE2_PID}"
    term_pid "TiDB keyspace1" "${TIDB_KEYSPACE1_PID}"
    term_pid "TiKV" "${TIKV_PID}"
    term_pid "PD" "${PD_PID}"

    for _ in $(seq 1 10); do
        alive=0
        for var in "${required_vars[@]}"; do
            if is_pid_alive "${!var}"; then
                alive=1
                break
            fi
        done
        [[ "${alive}" == "0" ]] && break
        sleep 1
    done

    kill_pid "TiDB keyspace2" "${TIDB_KEYSPACE2_PID}"
    kill_pid "TiDB keyspace1" "${TIDB_KEYSPACE1_PID}"
    kill_pid "TiKV" "${TIKV_PID}"
    kill_pid "PD" "${PD_PID}"
}

main "$@"
