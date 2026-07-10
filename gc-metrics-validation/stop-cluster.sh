#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CLUSTER_ENV="${CLUSTER_ENV:-${SCRIPT_DIR}/output/cluster.env}"
DRY_RUN="${GC_METRICS_VALIDATION_STOP_DRY_RUN:-0}"

die() {
    echo "Error: $*" >&2
    exit 1
}

warn() {
    echo "Warning: $*" >&2
}

read_cluster_env() {
    local line
    local name
    local encoded
    local decoded

    [[ -f "${CLUSTER_ENV}" ]] || die "cluster env not found: ${CLUSTER_ENV}"

    while IFS= read -r line || [[ -n "${line}" ]]; do
        [[ -n "${line}" ]] || continue
        [[ "${line}" =~ ^([A-Z0-9_]+)=(.*)$ ]] || die "invalid cluster env line: ${line}"
        name="${BASH_REMATCH[1]}"
        encoded="${BASH_REMATCH[2]}"

        is_allowed_env_name "${name}" || die "unexpected variable in ${CLUSTER_ENV}: ${name}"
        decoded="$(decode_env_value "${encoded}")" || die "unsafe value for ${name} in ${CLUSTER_ENV}"
        printf -v "${name}" '%s' "${decoded}"
    done <"${CLUSTER_ENV}"
}

is_allowed_env_name() {
    local name="$1"

    case "${name}" in
    DATA_DIR | PD_CLIENT_PORT | PD_PEER_PORT | PD_ADDR | PD_URL | \
        TIKV_PORT | TIKV_STATUS_PORT | TIKV_METRICS_URL | TIKV_WORKER_PORT | \
        TIDB_KEYSPACE1_PORT | TIDB_KEYSPACE1_STATUS_PORT | TIDB_KEYSPACE2_PORT | TIDB_KEYSPACE2_STATUS_PORT | \
        GRAFANA_PORT | GRAFANA_URL | GRAFANA_DASHBOARD_URL | IMPORT_TIKV_DASHBOARD | TIKV_DASHBOARD_FILE | \
        TIDB_BIN | PD_BIN | TIKV_BIN | TIKV_WORKER_BIN | \
        PD_DATA_DIR | TIKV_DATA_DIR | TIDB_SYSTEM_BOOTSTRAP_TEMP_DIR | TIDB_KEYSPACE1_TEMP_DIR | TIDB_KEYSPACE2_TEMP_DIR | \
        PD_LOG_FILE | TIKV_LOG_FILE | TIKV_WORKER_LOG_FILE | TIDB_SYSTEM_BOOTSTRAP_LOG_FILE | \
        TIDB_KEYSPACE1_LOG_FILE | TIDB_KEYSPACE2_LOG_FILE | \
        PLAYGROUND_TAG | PLAYGROUND_PID | PLAYGROUND_LOG_FILE | \
        MINIO_ENDPOINT | MINIO_BUCKET | MINIO_CONTAINER_NAME | MINIO_STARTED_BY_SCRIPT | MINIO_CONSOLE_URL | \
        TIDB_KEYSPACE2_PID)
        return 0
        ;;
    *)
        return 1
        ;;
    esac
}

decode_env_value() {
    local encoded="$1"
    local body
    local decoded=""
    local i
    local char
    local escaped

    [[ "${encoded}" == \$\'*\' ]] || return 1
    body="${encoded:2:${#encoded}-3}"

    for ((i = 0; i < ${#body}; i++)); do
        char="${body:i:1}"
        if [[ "${char}" == "\\" ]]; then
            ((i++))
            ((i < ${#body})) || return 1
            escaped="${body:i:1}"
            case "${escaped}" in
            "\\")
                decoded+="\\"
                ;;
            "'")
                decoded+="'"
                ;;
            t)
                decoded+=$'\t'
                ;;
            n)
                decoded+=$'\n'
                ;;
            r)
                decoded+=$'\r'
                ;;
            *)
                return 1
                ;;
            esac
            continue
        fi

        [[ "${char}" != "'" ]] || return 1
        decoded+="${char}"
    done

    printf '%s' "${decoded}"
}

is_pid_alive() {
    local pid="$1"

    [[ -n "${pid}" ]] && kill -0 "${pid}" >/dev/null 2>&1
}

cmdline_has_arg() {
    local pid="$1"
    local expected="$2"

    [[ -r "/proc/${pid}/cmdline" ]] || return 1
    tr '\0' '\n' <"/proc/${pid}/cmdline" | grep -Fx -- "${expected}" >/dev/null 2>&1
}

cmdline_contains() {
    local pid="$1"
    local expected="$2"

    [[ -r "/proc/${pid}/cmdline" ]] || return 1
    tr '\0' '\n' <"/proc/${pid}/cmdline" | grep -F -- "${expected}" >/dev/null 2>&1
}

cmdline_first_arg_matches() {
    local pid="$1"
    local expected="$2"
    local first_arg

    [[ -r "/proc/${pid}/cmdline" ]] || return 1
    IFS= read -r -d '' first_arg <"/proc/${pid}/cmdline" || true
    [[ "${first_arg}" == "${expected}" ]]
}

process_matches_tidb_keyspace2() {
    local pid="$1"

    is_pid_alive "${pid}" || return 1
    cmdline_first_arg_matches "${pid}" "${TIDB_BIN}" || return 1
    cmdline_has_arg "${pid}" "--store=tikv" || return 1
    cmdline_has_arg "${pid}" "--path=127.0.0.1:${PD_CLIENT_PORT}" || return 1
    cmdline_has_arg "${pid}" "-P=${TIDB_KEYSPACE2_PORT}" || return 1
    cmdline_has_arg "${pid}" "--status=${TIDB_KEYSPACE2_STATUS_PORT}" || return 1
    cmdline_has_arg "${pid}" "--temp-dir=${TIDB_KEYSPACE2_TEMP_DIR}" || return 1
    cmdline_has_arg "${pid}" "--log-file=${TIDB_KEYSPACE2_LOG_FILE}" || return 1
}

process_matches_playground() {
    local pid="$1"

    is_pid_alive "${pid}" || return 1
    cmdline_contains "${pid}" "playground" || return 1
    cmdline_contains "${pid}" "${PLAYGROUND_TAG}" || return 1
}

term_process() {
    local name="$1"
    local pid="$2"
    local matcher="$3"

    [[ -n "${pid}" ]] || return 1

    if [[ "${DRY_RUN}" == "1" ]]; then
        echo "Stopping ${name} (${pid}) [dry-run]"
        return 0
    fi

    if ! is_pid_alive "${pid}"; then
        return 1
    fi

    if ! "${matcher}" "${pid}"; then
        warn "skipping ${name} (${pid}); process identity does not match ${CLUSTER_ENV}"
        return 1
    fi

    echo "Stopping ${name} (${pid})"
    kill -TERM "${pid}" >/dev/null 2>&1 || true
    return 0
}

kill_process() {
    local name="$1"
    local pid="$2"
    local matcher="$3"

    [[ -n "${pid}" ]] || return

    if [[ "${DRY_RUN}" == "1" ]]; then
        return
    fi

    if ! is_pid_alive "${pid}"; then
        return
    fi

    if ! "${matcher}" "${pid}"; then
        warn "skipping ${name} (${pid}); process identity does not match ${CLUSTER_ENV}"
        return
    fi

    echo "Killing ${name} (${pid})"
    kill -KILL "${pid}" >/dev/null 2>&1 || true
}

wait_until_stopped() {
    local keyspace2_pid="$1"
    local playground_pid="$2"
    local alive

    [[ "${DRY_RUN}" == "0" ]] || return 0

    for _ in $(seq 1 20); do
        alive=0
        if [[ -n "${keyspace2_pid}" ]] && process_matches_tidb_keyspace2 "${keyspace2_pid}"; then
            alive=1
        fi
        if [[ -n "${playground_pid}" ]] && process_matches_playground "${playground_pid}"; then
            alive=1
        fi
        [[ "${alive}" == "0" ]] && return
        sleep 1
    done
}

stop_minio_if_owned() {
    if [[ "${MINIO_STARTED_BY_SCRIPT:-0}" != "1" || -z "${MINIO_CONTAINER_NAME:-}" ]]; then
        return
    fi

    if [[ "${DRY_RUN}" == "1" ]]; then
        echo "Stopping MinIO container ${MINIO_CONTAINER_NAME} [dry-run]"
        return
    fi

    if ! command -v docker >/dev/null 2>&1; then
        warn "docker not found; cannot stop MinIO container ${MINIO_CONTAINER_NAME}"
        return
    fi

    echo "Stopping MinIO container ${MINIO_CONTAINER_NAME}"
    docker stop "${MINIO_CONTAINER_NAME}" >/dev/null 2>&1 || true
}

main() {
    local required_vars=(
        DATA_DIR
        PD_CLIENT_PORT
        PD_ADDR
        PD_URL
        TIKV_PORT
        TIKV_STATUS_PORT
        TIKV_METRICS_URL
        TIDB_KEYSPACE1_PORT
        TIDB_KEYSPACE2_PORT
        TIDB_KEYSPACE2_STATUS_PORT
        TIDB_BIN
        PLAYGROUND_TAG
        PLAYGROUND_PID
        TIDB_KEYSPACE2_TEMP_DIR
        TIDB_KEYSPACE2_LOG_FILE
        TIDB_KEYSPACE2_PID
    )
    local var

    if [[ "${DRY_RUN}" != "0" && "${DRY_RUN}" != "1" ]]; then
        die "GC_METRICS_VALIDATION_STOP_DRY_RUN must be 0 or 1: ${DRY_RUN}"
    fi

    read_cluster_env

    for var in "${required_vars[@]}"; do
        [[ -n "${!var:-}" ]] || die "${var} is missing from ${CLUSTER_ENV}"
    done

    term_process "TiDB keyspace2" "${TIDB_KEYSPACE2_PID}" process_matches_tidb_keyspace2 || true
    term_process "tiup playground" "${PLAYGROUND_PID}" process_matches_playground || true
    wait_until_stopped "${TIDB_KEYSPACE2_PID}" "${PLAYGROUND_PID}"
    kill_process "TiDB keyspace2" "${TIDB_KEYSPACE2_PID}" process_matches_tidb_keyspace2
    kill_process "tiup playground" "${PLAYGROUND_PID}" process_matches_playground
    stop_minio_if_owned
}

main "$@"
