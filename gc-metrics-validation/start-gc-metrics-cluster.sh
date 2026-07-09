#!/usr/bin/env bash
#
# Start a local GC metrics validation cluster with two keyspace-bound TiDBs.

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUTPUT_DIR="${SCRIPT_DIR}/output"
WAIT_MYSQL_SCRIPT="${SCRIPT_DIR}/scripts/wait-mysql.sh"

TIDB_REPO="${TIDB_REPO:-${HOME}/dev/pingcap/tidb}"
PD_REPO="${PD_REPO:-${HOME}/dev/pingcap/pd}"
TIKV_REPO="${TIKV_REPO:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
TIDB_BIN="${TIDB_BIN:-${TIDB_REPO}/bin/tidb-server}"
PD_BIN="${PD_BIN:-${PD_REPO}/bin/pd-server}"
TIKV_BIN="${TIKV_BIN:-}"

PD_CLIENT_PORT="${PD_CLIENT_PORT:-2379}"
PD_PEER_PORT="${PD_PEER_PORT:-2380}"
TIKV_PORT="${TIKV_PORT:-20160}"
TIKV_STATUS_PORT="${TIKV_STATUS_PORT:-20180}"
TIDB_SYSTEM_BOOTSTRAP_PORT="${TIDB_SYSTEM_BOOTSTRAP_PORT:-4000}"
TIDB_SYSTEM_BOOTSTRAP_STATUS_PORT="${TIDB_SYSTEM_BOOTSTRAP_STATUS_PORT:-10080}"
TIDB_KEYSPACE1_PORT="${TIDB_KEYSPACE1_PORT:-4001}"
TIDB_KEYSPACE1_STATUS_PORT="${TIDB_KEYSPACE1_STATUS_PORT:-10081}"
TIDB_KEYSPACE2_PORT="${TIDB_KEYSPACE2_PORT:-4002}"
TIDB_KEYSPACE2_STATUS_PORT="${TIDB_KEYSPACE2_STATUS_PORT:-10082}"
GC_METRICS_THRESHOLD="${GC_METRICS_THRESHOLD:-1MiB}"
DETACH="${DETACH:-0}"
DATA_DIR="${DATA_DIR:-}"

pids=()
PD_PID=""
TIKV_PID=""
TIDB_SYSTEM_BOOTSTRAP_PID=""
TIDB_KEYSPACE1_PID=""
TIDB_KEYSPACE2_PID=""
PD_DATA_DIR=""
TIKV_DATA_DIR=""
TIDB_SYSTEM_BOOTSTRAP_TEMP_DIR=""
TIDB_KEYSPACE1_TEMP_DIR=""
TIDB_KEYSPACE2_TEMP_DIR=""
PD_LOG_FILE=""
TIKV_LOG_FILE=""
TIDB_SYSTEM_BOOTSTRAP_LOG_FILE=""
TIDB_KEYSPACE1_LOG_FILE=""
TIDB_KEYSPACE2_LOG_FILE=""

die() {
    echo "Error: $*" >&2
    exit 1
}

find_tikv_bin() {
    if [[ -n "${TIKV_BIN}" ]]; then
        echo "${TIKV_BIN}"
        return
    fi

    if [[ -x "${TIKV_REPO}/target/release/tikv-server" ]]; then
        echo "${TIKV_REPO}/target/release/tikv-server"
        return
    fi

    echo "${TIKV_REPO}/bin/tikv-server"
}

require_executable() {
    local name="$1"
    local path="$2"

    [[ -x "${path}" ]] || die "${name} binary is not executable: ${path}"
}

require_next_gen() {
    local name="$1"
    local path="$2"
    local version

    version="$("${path}" -V 2>&1)" || die "failed to run '${path} -V'"
    if ! grep -q "Kernel Type: Next Generation" <<<"${version}"; then
        echo "${version}" >&2
        die "${name} is not a Next Generation binary"
    fi
}

require_cloud_storage_engine() {
    local path="$1"
    local version

    version="$("${path}" -V 2>&1)" || die "failed to run '${path} -V'"
    if ! grep -q "Cloud Storage Engine" <<<"${version}"; then
        echo "${version}" >&2
        die "TiKV binary does not look like a cloud-storage-engine build"
    fi
}

check_port() {
    local port="$1"

    [[ "${port}" =~ ^[0-9]+$ ]] || die "port must be numeric: ${port}"
    ((port >= 1 && port <= 65535)) || die "port out of range: ${port}"

    if (echo >/dev/tcp/127.0.0.1/"${port}") >/dev/null 2>&1; then
        die "127.0.0.1:${port} is already in use"
    fi
}

check_processes() {
    local pid

    for pid in "${pids[@]}"; do
        if ! kill -0 "${pid}" >/dev/null 2>&1; then
            wait "${pid}" || true
            die "a cluster process exited early; check logs under ${DATA_DIR}/logs"
        fi
    done
}

remove_pid() {
    local target="$1"
    local pid
    local remaining=()

    for pid in "${pids[@]}"; do
        if [[ "${pid}" != "${target}" ]]; then
            remaining+=("${pid}")
        fi
    done

    pids=("${remaining[@]}")
}

wait_port() {
    local name="$1"
    local port="$2"

    for _ in $(seq 1 60); do
        if (echo >/dev/tcp/127.0.0.1/"${port}") >/dev/null 2>&1; then
            return
        fi
        check_processes
        sleep 1
    done

    die "timed out waiting for ${name} on 127.0.0.1:${port}"
}

stop_system_bootstrap_tidb() {
    local pid="${TIDB_SYSTEM_BOOTSTRAP_PID}"

    [[ -n "${pid}" ]] || return

    if kill -0 "${pid}" >/dev/null 2>&1; then
        kill -TERM "${pid}" >/dev/null 2>&1 || true
    fi

    for _ in $(seq 1 10); do
        if ! kill -0 "${pid}" >/dev/null 2>&1; then
            break
        fi
        sleep 1
    done

    if kill -0 "${pid}" >/dev/null 2>&1; then
        kill -KILL "${pid}" >/dev/null 2>&1 || true
    fi

    wait "${pid}" >/dev/null 2>&1 || true
    remove_pid "${pid}"
    TIDB_SYSTEM_BOOTSTRAP_PID=""
}

cleanup() {
    local pid
    local i
    local alive

    trap - EXIT INT TERM

    for ((i = ${#pids[@]} - 1; i >= 0; i--)); do
        pid="${pids[$i]}"
        if kill -0 "${pid}" >/dev/null 2>&1; then
            kill "${pid}" >/dev/null 2>&1 || true
        fi
    done

    for _ in $(seq 1 10); do
        alive=0
        for pid in "${pids[@]:-}"; do
            if kill -0 "${pid}" >/dev/null 2>&1; then
                alive=1
                break
            fi
        done
        [[ "${alive}" == "0" ]] && break
        sleep 1
    done

    for pid in "${pids[@]:-}"; do
        if kill -0 "${pid}" >/dev/null 2>&1; then
            kill -KILL "${pid}" >/dev/null 2>&1 || true
        fi
        wait "${pid}" >/dev/null 2>&1 || true
    done
}

render_tikv_config() {
    awk -v threshold="${GC_METRICS_THRESHOLD}" \
        '{ gsub("__GC_METRICS_THRESHOLD__", threshold); print }' \
        "${SCRIPT_DIR}/config/tikv.toml.tpl" >"${DATA_DIR}/config/tikv.toml"
}

write_cluster_env() {
    local env_file="${OUTPUT_DIR}/cluster.env"
    local tmp_file="${env_file}.tmp"

    : >"${tmp_file}"
    write_env_var "${tmp_file}" DATA_DIR "${DATA_DIR}"
    write_env_var "${tmp_file}" PD_CLIENT_PORT "${PD_CLIENT_PORT}"
    write_env_var "${tmp_file}" PD_PEER_PORT "${PD_PEER_PORT}"
    write_env_var "${tmp_file}" PD_ADDR "127.0.0.1:${PD_CLIENT_PORT}"
    write_env_var "${tmp_file}" PD_URL "http://127.0.0.1:${PD_CLIENT_PORT}"
    write_env_var "${tmp_file}" TIKV_PORT "${TIKV_PORT}"
    write_env_var "${tmp_file}" TIKV_STATUS_PORT "${TIKV_STATUS_PORT}"
    write_env_var "${tmp_file}" TIKV_METRICS_URL "http://127.0.0.1:${TIKV_STATUS_PORT}/metrics"
    write_env_var "${tmp_file}" TIDB_KEYSPACE1_PORT "${TIDB_KEYSPACE1_PORT}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE1_STATUS_PORT "${TIDB_KEYSPACE1_STATUS_PORT}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE2_PORT "${TIDB_KEYSPACE2_PORT}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE2_STATUS_PORT "${TIDB_KEYSPACE2_STATUS_PORT}"
    write_env_var "${tmp_file}" TIDB_BIN "${TIDB_BIN}"
    write_env_var "${tmp_file}" PD_BIN "${PD_BIN}"
    write_env_var "${tmp_file}" TIKV_BIN "${TIKV_BIN}"
    write_env_var "${tmp_file}" PD_DATA_DIR "${PD_DATA_DIR}"
    write_env_var "${tmp_file}" TIKV_DATA_DIR "${TIKV_DATA_DIR}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE1_TEMP_DIR "${TIDB_KEYSPACE1_TEMP_DIR}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE2_TEMP_DIR "${TIDB_KEYSPACE2_TEMP_DIR}"
    write_env_var "${tmp_file}" PD_LOG_FILE "${PD_LOG_FILE}"
    write_env_var "${tmp_file}" TIKV_LOG_FILE "${TIKV_LOG_FILE}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE1_LOG_FILE "${TIDB_KEYSPACE1_LOG_FILE}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE2_LOG_FILE "${TIDB_KEYSPACE2_LOG_FILE}"
    write_env_var "${tmp_file}" PD_PID "${PD_PID}"
    write_env_var "${tmp_file}" TIKV_PID "${TIKV_PID}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE1_PID "${TIDB_KEYSPACE1_PID}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE2_PID "${TIDB_KEYSPACE2_PID}"
    mv "${tmp_file}" "${env_file}"
}

write_env_var() {
    local file="$1"
    local name="$2"
    local value="$3"

    printf '%s=' "${name}" >>"${file}"
    encode_env_value "${value}" >>"${file}"
    printf '\n' >>"${file}"
}

encode_env_value() {
    local value="$1"
    local encoded=""
    local i
    local char

    for ((i = 0; i < ${#value}; i++)); do
        char="${value:i:1}"
        case "${char}" in
        "\\")
            encoded+="\\\\"
            ;;
        "'")
            encoded+="\\'"
            ;;
        $'\t')
            encoded+="\\t"
            ;;
        $'\n')
            encoded+="\\n"
            ;;
        $'\r')
            encoded+="\\r"
            ;;
        *)
            encoded+="${char}"
            ;;
        esac
    done

    printf "\$'%s'" "${encoded}"
}

main() {
    TIKV_BIN="$(find_tikv_bin)"

    require_executable "TiDB" "${TIDB_BIN}"
    require_executable "PD" "${PD_BIN}"
    require_executable "TiKV" "${TIKV_BIN}"
    require_next_gen "TiDB" "${TIDB_BIN}"
    require_next_gen "PD" "${PD_BIN}"
    require_cloud_storage_engine "${TIKV_BIN}"

    check_port "${PD_CLIENT_PORT}"
    check_port "${PD_PEER_PORT}"
    check_port "${TIKV_PORT}"
    check_port "${TIKV_STATUS_PORT}"
    check_port "${TIDB_SYSTEM_BOOTSTRAP_PORT}"
    check_port "${TIDB_SYSTEM_BOOTSTRAP_STATUS_PORT}"
    check_port "${TIDB_KEYSPACE1_PORT}"
    check_port "${TIDB_KEYSPACE1_STATUS_PORT}"
    check_port "${TIDB_KEYSPACE2_PORT}"
    check_port "${TIDB_KEYSPACE2_STATUS_PORT}"

    if [[ -z "${DATA_DIR}" ]]; then
        DATA_DIR="$(mktemp -d "${TMPDIR:-/tmp}/tidb-x-gc-metrics.XXXXXXXXXX")"
    else
        mkdir -p "${DATA_DIR}"
        DATA_DIR="$(cd "${DATA_DIR}" && pwd)"
    fi

    mkdir -p \
        "${DATA_DIR}/pd/data" \
        "${DATA_DIR}/tikv/data" \
        "${DATA_DIR}/tidb/system/tmp" \
        "${DATA_DIR}/tidb/keyspace1/tmp" \
        "${DATA_DIR}/tidb/keyspace2/tmp" \
        "${DATA_DIR}/logs" \
        "${DATA_DIR}/config" \
        "${OUTPUT_DIR}"

    PD_DATA_DIR="${DATA_DIR}/pd/data"
    TIKV_DATA_DIR="${DATA_DIR}/tikv/data"
    TIDB_SYSTEM_BOOTSTRAP_TEMP_DIR="${DATA_DIR}/tidb/system/tmp"
    TIDB_KEYSPACE1_TEMP_DIR="${DATA_DIR}/tidb/keyspace1/tmp"
    TIDB_KEYSPACE2_TEMP_DIR="${DATA_DIR}/tidb/keyspace2/tmp"
    PD_LOG_FILE="${DATA_DIR}/logs/pd.log"
    TIKV_LOG_FILE="${DATA_DIR}/logs/tikv.log"
    TIDB_SYSTEM_BOOTSTRAP_LOG_FILE="${DATA_DIR}/logs/tidb-system-bootstrap.log"
    TIDB_KEYSPACE1_LOG_FILE="${DATA_DIR}/logs/tidb-keyspace1.log"
    TIDB_KEYSPACE2_LOG_FILE="${DATA_DIR}/logs/tidb-keyspace2.log"

    cp "${SCRIPT_DIR}/config/pd.toml" "${DATA_DIR}/config/pd.toml"
    render_tikv_config

    trap cleanup EXIT INT TERM

    "${PD_BIN}" \
        --name=pd \
        --config="${DATA_DIR}/config/pd.toml" \
        --data-dir="${PD_DATA_DIR}" \
        --client-urls="http://127.0.0.1:${PD_CLIENT_PORT}" \
        --advertise-client-urls="http://127.0.0.1:${PD_CLIENT_PORT}" \
        --peer-urls="http://127.0.0.1:${PD_PEER_PORT}" \
        --advertise-peer-urls="http://127.0.0.1:${PD_PEER_PORT}" \
        --initial-cluster="pd=http://127.0.0.1:${PD_PEER_PORT}" \
        --force-new-cluster \
        --log-file="${PD_LOG_FILE}" &
    PD_PID="$!"
    pids+=("${PD_PID}")
    wait_port "PD" "${PD_CLIENT_PORT}"

    "${TIKV_BIN}" \
        --config="${DATA_DIR}/config/tikv.toml" \
        --data-dir="${TIKV_DATA_DIR}" \
        --addr="127.0.0.1:${TIKV_PORT}" \
        --advertise-addr="127.0.0.1:${TIKV_PORT}" \
        --status-addr="127.0.0.1:${TIKV_STATUS_PORT}" \
        --pd-endpoints="127.0.0.1:${PD_CLIENT_PORT}" \
        --log-file="${TIKV_LOG_FILE}" &
    TIKV_PID="$!"
    pids+=("${TIKV_PID}")
    wait_port "TiKV status" "${TIKV_STATUS_PORT}"

    NEXT_GEN=1 "${TIDB_BIN}" \
        --store=tikv \
        --path="127.0.0.1:${PD_CLIENT_PORT}" \
        --host=127.0.0.1 \
        -P="${TIDB_SYSTEM_BOOTSTRAP_PORT}" \
        --status="${TIDB_SYSTEM_BOOTSTRAP_STATUS_PORT}" \
        --keyspace-name=SYSTEM \
        --tidb-service-scope=dxf_service \
        --temp-dir="${TIDB_SYSTEM_BOOTSTRAP_TEMP_DIR}" \
        --log-file="${TIDB_SYSTEM_BOOTSTRAP_LOG_FILE}" &
    TIDB_SYSTEM_BOOTSTRAP_PID="$!"
    pids+=("${TIDB_SYSTEM_BOOTSTRAP_PID}")
    wait_port "TiDB SYSTEM bootstrap" "${TIDB_SYSTEM_BOOTSTRAP_PORT}"
    check_processes
    "${WAIT_MYSQL_SCRIPT}" 127.0.0.1 "${TIDB_SYSTEM_BOOTSTRAP_PORT}" "TiDB SYSTEM bootstrap" 60
    check_processes
    stop_system_bootstrap_tidb
    check_processes

    NEXT_GEN=1 "${TIDB_BIN}" \
        --store=tikv \
        --path="127.0.0.1:${PD_CLIENT_PORT}" \
        --host=127.0.0.1 \
        -P="${TIDB_KEYSPACE1_PORT}" \
        --status="${TIDB_KEYSPACE1_STATUS_PORT}" \
        --keyspace-name=keyspace1 \
        --tidb-service-scope=dxf_service \
        --temp-dir="${TIDB_KEYSPACE1_TEMP_DIR}" \
        --log-file="${TIDB_KEYSPACE1_LOG_FILE}" &
    TIDB_KEYSPACE1_PID="$!"
    pids+=("${TIDB_KEYSPACE1_PID}")
    wait_port "TiDB keyspace1" "${TIDB_KEYSPACE1_PORT}"
    check_processes
    "${WAIT_MYSQL_SCRIPT}" 127.0.0.1 "${TIDB_KEYSPACE1_PORT}" "TiDB keyspace1 SQL" 60
    check_processes

    NEXT_GEN=1 "${TIDB_BIN}" \
        --store=tikv \
        --path="127.0.0.1:${PD_CLIENT_PORT}" \
        --host=127.0.0.1 \
        -P="${TIDB_KEYSPACE2_PORT}" \
        --status="${TIDB_KEYSPACE2_STATUS_PORT}" \
        --keyspace-name=keyspace2 \
        --tidb-service-scope=dxf_service \
        --temp-dir="${TIDB_KEYSPACE2_TEMP_DIR}" \
        --log-file="${TIDB_KEYSPACE2_LOG_FILE}" &
    TIDB_KEYSPACE2_PID="$!"
    pids+=("${TIDB_KEYSPACE2_PID}")
    wait_port "TiDB keyspace2" "${TIDB_KEYSPACE2_PORT}"
    check_processes
    "${WAIT_MYSQL_SCRIPT}" 127.0.0.1 "${TIDB_KEYSPACE2_PORT}" "TiDB keyspace2 SQL" 60
    check_processes

    write_cluster_env

    printf 'Data dir:            %s\n' "${DATA_DIR}"
    printf 'Connect keyspace1:   mysql --comments --host 127.0.0.1 --port %s -u root\n' "${TIDB_KEYSPACE1_PORT}"
    printf 'Connect keyspace2:   mysql --comments --host 127.0.0.1 --port %s -u root\n' "${TIDB_KEYSPACE2_PORT}"
    printf 'TiKV metrics:        http://127.0.0.1:%s/metrics\n' "${TIKV_STATUS_PORT}"
    printf 'TiDB Dashboard:      http://127.0.0.1:%s/dashboard\n' "${PD_CLIENT_PORT}"
    echo
    echo "Cluster env:         ${OUTPUT_DIR}/cluster.env"
    echo "Logs:                ${DATA_DIR}/logs"

    if [[ "${DETACH}" == "1" ]]; then
        trap - EXIT INT TERM
        echo "Cluster is running in detached mode."
        return
    fi

    echo "Press Ctrl-C to stop the cluster."
    wait -n "${pids[@]}"
}

main "$@"
