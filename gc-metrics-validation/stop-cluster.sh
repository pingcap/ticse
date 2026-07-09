#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CLUSTER_ENV="${CLUSTER_ENV:-${SCRIPT_DIR}/output/cluster.env}"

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
    DATA_DIR | PD_CLIENT_PORT | PD_PEER_PORT | PD_ADDR | PD_URL | TIKV_PORT | TIKV_STATUS_PORT | TIKV_METRICS_URL | \
        TIDB_KEYSPACE1_PORT | TIDB_KEYSPACE1_STATUS_PORT | TIDB_KEYSPACE2_PORT | TIDB_KEYSPACE2_STATUS_PORT | \
        TIDB_BIN | PD_BIN | TIKV_BIN | PD_DATA_DIR | TIKV_DATA_DIR | TIDB_KEYSPACE1_TEMP_DIR | TIDB_KEYSPACE2_TEMP_DIR | \
        PD_LOG_FILE | TIKV_LOG_FILE | TIDB_KEYSPACE1_LOG_FILE | TIDB_KEYSPACE2_LOG_FILE | \
        PD_PID | TIKV_PID | TIDB_KEYSPACE1_PID | TIDB_KEYSPACE2_PID)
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

cmdline_first_arg_matches() {
    local pid="$1"
    local expected="$2"
    local first_arg

    [[ -r "/proc/${pid}/cmdline" ]] || return 1
    IFS= read -r -d '' first_arg <"/proc/${pid}/cmdline" || true
    [[ "${first_arg}" == "${expected}" ]]
}

process_matches_role() {
    local pid="$1"
    local role="$2"

    is_pid_alive "${pid}" || return 1

    case "${role}" in
    pd)
        cmdline_first_arg_matches "${pid}" "${PD_BIN}" &&
            cmdline_has_arg "${pid}" "--name=pd" &&
            cmdline_has_arg "${pid}" "--data-dir=${PD_DATA_DIR}" &&
            cmdline_has_arg "${pid}" "--client-urls=http://127.0.0.1:${PD_CLIENT_PORT}" &&
            cmdline_has_arg "${pid}" "--log-file=${PD_LOG_FILE}"
        ;;
    tikv)
        cmdline_first_arg_matches "${pid}" "${TIKV_BIN}" &&
            cmdline_has_arg "${pid}" "--data-dir=${TIKV_DATA_DIR}" &&
            cmdline_has_arg "${pid}" "--addr=127.0.0.1:${TIKV_PORT}" &&
            cmdline_has_arg "${pid}" "--status-addr=127.0.0.1:${TIKV_STATUS_PORT}" &&
            cmdline_has_arg "${pid}" "--pd-endpoints=127.0.0.1:${PD_CLIENT_PORT}" &&
            cmdline_has_arg "${pid}" "--log-file=${TIKV_LOG_FILE}"
        ;;
    tidb-keyspace1)
        cmdline_first_arg_matches "${pid}" "${TIDB_BIN}" &&
            cmdline_has_arg "${pid}" "--store=tikv" &&
            cmdline_has_arg "${pid}" "--path=127.0.0.1:${PD_CLIENT_PORT}" &&
            cmdline_has_arg "${pid}" "-P=${TIDB_KEYSPACE1_PORT}" &&
            cmdline_has_arg "${pid}" "--status=${TIDB_KEYSPACE1_STATUS_PORT}" &&
            cmdline_has_arg "${pid}" "--keyspace-name=keyspace1" &&
            cmdline_has_arg "${pid}" "--temp-dir=${TIDB_KEYSPACE1_TEMP_DIR}" &&
            cmdline_has_arg "${pid}" "--log-file=${TIDB_KEYSPACE1_LOG_FILE}"
        ;;
    tidb-keyspace2)
        cmdline_first_arg_matches "${pid}" "${TIDB_BIN}" &&
            cmdline_has_arg "${pid}" "--store=tikv" &&
            cmdline_has_arg "${pid}" "--path=127.0.0.1:${PD_CLIENT_PORT}" &&
            cmdline_has_arg "${pid}" "-P=${TIDB_KEYSPACE2_PORT}" &&
            cmdline_has_arg "${pid}" "--status=${TIDB_KEYSPACE2_STATUS_PORT}" &&
            cmdline_has_arg "${pid}" "--keyspace-name=keyspace2" &&
            cmdline_has_arg "${pid}" "--temp-dir=${TIDB_KEYSPACE2_TEMP_DIR}" &&
            cmdline_has_arg "${pid}" "--log-file=${TIDB_KEYSPACE2_LOG_FILE}"
        ;;
    *)
        return 1
        ;;
    esac
}

term_pid() {
    local name="$1"
    local pid="$2"
    local role="$3"

    if is_pid_alive "${pid}"; then
        if ! process_matches_role "${pid}" "${role}"; then
            warn "skipping ${name} (${pid}); process identity does not match ${CLUSTER_ENV}"
            return 1
        fi

        echo "Stopping ${name} (${pid})"
        kill -TERM "${pid}" >/dev/null 2>&1 || true
        return 0
    fi

    return 1
}

kill_pid() {
    local name="$1"
    local pid="$2"
    local role="$3"

    if is_pid_alive "${pid}"; then
        if ! process_matches_role "${pid}" "${role}"; then
            warn "skipping ${name} (${pid}); process identity does not match ${CLUSTER_ENV}"
            return
        fi

        echo "Killing ${name} (${pid})"
        kill -KILL "${pid}" >/dev/null 2>&1 || true
    fi
}

main() {
    local required_vars=(
        DATA_DIR
        PD_CLIENT_PORT
        TIKV_PORT
        TIKV_STATUS_PORT
        PD_PEER_PORT
        PD_ADDR
        PD_URL
        TIKV_METRICS_URL
        TIDB_KEYSPACE1_PORT
        TIDB_KEYSPACE1_STATUS_PORT
        TIDB_KEYSPACE2_PORT
        TIDB_KEYSPACE2_STATUS_PORT
        TIDB_BIN
        PD_BIN
        TIKV_BIN
        PD_DATA_DIR
        TIKV_DATA_DIR
        TIDB_KEYSPACE1_TEMP_DIR
        TIDB_KEYSPACE2_TEMP_DIR
        PD_LOG_FILE
        TIKV_LOG_FILE
        TIDB_KEYSPACE1_LOG_FILE
        TIDB_KEYSPACE2_LOG_FILE
        TIDB_KEYSPACE2_PID
        TIDB_KEYSPACE1_PID
        TIKV_PID
        PD_PID
    )
    local role_order=(
        tidb-keyspace2
        tidb-keyspace1
        tikv
        pd
    )
    local var
    local role
    local pid
    local alive
    declare -A confirmed_pids=()

    read_cluster_env

    for var in "${required_vars[@]}"; do
        [[ -n "${!var:-}" ]] || die "${var} is missing from ${CLUSTER_ENV}"
    done

    if term_pid "TiDB keyspace2" "${TIDB_KEYSPACE2_PID}" "tidb-keyspace2"; then
        confirmed_pids[tidb-keyspace2]="${TIDB_KEYSPACE2_PID}"
    fi
    if term_pid "TiDB keyspace1" "${TIDB_KEYSPACE1_PID}" "tidb-keyspace1"; then
        confirmed_pids[tidb-keyspace1]="${TIDB_KEYSPACE1_PID}"
    fi
    if term_pid "TiKV" "${TIKV_PID}" "tikv"; then
        confirmed_pids[tikv]="${TIKV_PID}"
    fi
    if term_pid "PD" "${PD_PID}" "pd"; then
        confirmed_pids[pd]="${PD_PID}"
    fi

    for _ in $(seq 1 10); do
        alive=0
        for role in "${role_order[@]}"; do
            pid="${confirmed_pids[${role}]:-}"
            if [[ -n "${pid}" ]] && process_matches_role "${pid}" "${role}"; then
                alive=1
                break
            fi
        done
        [[ "${alive}" == "0" ]] && break
        sleep 1
    done

    kill_pid "TiDB keyspace2" "${confirmed_pids[tidb-keyspace2]:-}" "tidb-keyspace2"
    kill_pid "TiDB keyspace1" "${confirmed_pids[tidb-keyspace1]:-}" "tidb-keyspace1"
    kill_pid "TiKV" "${confirmed_pids[tikv]:-}" "tikv"
    kill_pid "PD" "${confirmed_pids[pd]:-}" "pd"
}

main "$@"
