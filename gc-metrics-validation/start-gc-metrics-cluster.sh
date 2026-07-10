#!/usr/bin/env bash
#
# Start a local GC metrics validation cluster through tiup playground tidb-x.

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUTPUT_DIR="${SCRIPT_DIR}/output"
WAIT_MYSQL_SCRIPT="${SCRIPT_DIR}/scripts/wait-mysql.sh"
WAIT_HTTP_SCRIPT="${SCRIPT_DIR}/scripts/wait-http.sh"
IMPORT_TIKV_DASHBOARD_SCRIPT="${SCRIPT_DIR}/scripts/import-tikv-dashboard.sh"

TIDB_REPO="${TIDB_REPO:-${HOME}/dev/pingcap/tidb}"
PD_REPO="${PD_REPO:-${HOME}/dev/pingcap/pd}"
TIKV_REPO="${TIKV_REPO:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
TIDB_BIN="${TIDB_BIN:-${TIDB_REPO}/bin/tidb-server}"
PD_BIN="${PD_BIN:-${PD_REPO}/bin/pd-server}"
TIKV_BIN="${TIKV_BIN:-}"
TIKV_WORKER_BIN="${TIKV_WORKER_BIN:-}"
TIUP_BIN="${TIUP_BIN:-tiup}"
TIUP_PLAYGROUND_VERSION="${TIUP_PLAYGROUND_VERSION:-nightly}"

PD_CLIENT_PORT="${PD_CLIENT_PORT:-2379}"
PD_PEER_PORT="${PD_PEER_PORT:-2380}"
TIKV_PORT="${TIKV_PORT:-20160}"
TIKV_STATUS_PORT="${TIKV_STATUS_PORT:-20180}"
TIKV_WORKER_PORT="${TIKV_WORKER_PORT:-19000}"
TIDB_SYSTEM_BOOTSTRAP_PORT="${TIDB_SYSTEM_BOOTSTRAP_PORT:-4000}"
TIDB_SYSTEM_BOOTSTRAP_STATUS_PORT="${TIDB_SYSTEM_BOOTSTRAP_STATUS_PORT:-10080}"
TIDB_KEYSPACE1_PORT="${TIDB_KEYSPACE1_PORT:-4001}"
TIDB_KEYSPACE1_STATUS_PORT="${TIDB_KEYSPACE1_STATUS_PORT:-10081}"
TIDB_KEYSPACE2_PORT="${TIDB_KEYSPACE2_PORT:-4002}"
TIDB_KEYSPACE2_STATUS_PORT="${TIDB_KEYSPACE2_STATUS_PORT:-10082}"
GRAFANA_PORT="${GRAFANA_PORT:-3000}"
IMPORT_TIKV_DASHBOARD="${IMPORT_TIKV_DASHBOARD:-1}"
TIKV_DASHBOARD_FILE="${TIKV_DASHBOARD_FILE:-}"
GC_METRICS_THRESHOLD="${GC_METRICS_THRESHOLD:-1MiB}"
DETACH="${DETACH:-0}"
DATA_DIR="${DATA_DIR:-}"

CSE_S3_ENDPOINT="${CSE_S3_ENDPOINT:-http://127.0.0.1:9000}"
CSE_BUCKET="${CSE_BUCKET:-tiflash}"
CSE_ACCESS_KEY="${CSE_ACCESS_KEY:-minioadmin}"
CSE_SECRET_KEY="${CSE_SECRET_KEY:-minioadmin}"
START_MINIO="${START_MINIO:-auto}"
MINIO_IMAGE="${MINIO_IMAGE:-minio/minio:latest}"
MINIO_PORT="${MINIO_PORT:-9000}"
MINIO_CONSOLE_PORT="${MINIO_CONSOLE_PORT:-9001}"
MINIO_CONTAINER_NAME="${MINIO_CONTAINER_NAME:-}"
MINIO_STARTED_BY_SCRIPT="0"

PLAYGROUND_TAG="${PLAYGROUND_TAG:-gc-metrics-validation-$(date +%Y%m%d%H%M%S)-$$}"
PLAYGROUND_PID=""
TIDB_KEYSPACE2_PID=""

PD_DATA_DIR=""
TIKV_DATA_DIR=""
TIDB_SYSTEM_BOOTSTRAP_TEMP_DIR=""
TIDB_KEYSPACE1_TEMP_DIR=""
TIDB_KEYSPACE2_TEMP_DIR=""
PD_LOG_FILE=""
TIKV_LOG_FILE=""
TIKV_WORKER_LOG_FILE=""
TIDB_SYSTEM_BOOTSTRAP_LOG_FILE=""
TIDB_KEYSPACE1_LOG_FILE=""
TIDB_KEYSPACE2_LOG_FILE=""
PLAYGROUND_LOG_FILE=""
GRAFANA_URL="http://127.0.0.1:${GRAFANA_PORT}"
GRAFANA_DASHBOARD_URL=""
MINIO_CONSOLE_URL="http://127.0.0.1:${MINIO_CONSOLE_PORT}"
CONFIG_DIR=""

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

find_tikv_worker_bin() {
    if [[ -n "${TIKV_WORKER_BIN}" ]]; then
        echo "${TIKV_WORKER_BIN}"
        return
    fi

    echo "$(dirname "${TIKV_BIN}")/tikv-worker"
}

require_executable() {
    local name="$1"
    local path="$2"

    [[ -x "${path}" ]] || die "${name} binary is not executable: ${path}"
}

require_command() {
    local name="$1"

    command -v "${name}" >/dev/null 2>&1 || die "required command not found: ${name}"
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

wait_port() {
    local name="$1"
    local port="$2"

    for _ in $(seq 1 90); do
        if (echo >/dev/tcp/127.0.0.1/"${port}") >/dev/null 2>&1; then
            return
        fi
        check_processes
        sleep 1
    done

    die "timed out waiting for ${name} on 127.0.0.1:${port}"
}

check_processes() {
    if [[ -n "${PLAYGROUND_PID}" ]] && ! kill -0 "${PLAYGROUND_PID}" >/dev/null 2>&1; then
        wait "${PLAYGROUND_PID}" || true
        die "tiup playground exited early; check ${PLAYGROUND_LOG_FILE}"
    fi

    if [[ -n "${TIDB_KEYSPACE2_PID}" ]] && ! kill -0 "${TIDB_KEYSPACE2_PID}" >/dev/null 2>&1; then
        wait "${TIDB_KEYSPACE2_PID}" || true
        die "TiDB keyspace2 exited early; check ${TIDB_KEYSPACE2_LOG_FILE}"
    fi
}

render_tikv_config() {
    awk -v threshold="${GC_METRICS_THRESHOLD}" \
        '{ gsub("__GC_METRICS_THRESHOLD__", threshold); print }' \
        "${SCRIPT_DIR}/config/tikv.toml.tpl" >"${CONFIG_DIR}/tikv.toml"
}

render_tidb_keyspace2_config() {
cat >"${CONFIG_DIR}/tidb-keyspace2.toml" <<'EOF'
disaggregated-tiflash = true
keyspace-name = "keyspace2"
split-table = false
use-autoscaler = false

[security]
auto-tls = true
EOF
}

sanitize_container_name() {
    local raw="$1"
    local sanitized

    sanitized="$(tr -cs 'A-Za-z0-9_.-' '-' <<<"${raw}")"
    sanitized="${sanitized#-}"
    sanitized="${sanitized%-}"
    [[ -n "${sanitized}" ]] || sanitized="gc-metrics-validation"
    echo "${sanitized}"
}

minio_is_ready() {
    curl -fsS "${CSE_S3_ENDPOINT}/minio/health/ready" >/dev/null 2>&1
}

start_minio() {
    case "${START_MINIO}" in
    auto | 0 | 1)
        ;;
    *)
        die "START_MINIO must be auto, 0, or 1: ${START_MINIO}"
        ;;
    esac

    if minio_is_ready; then
        MINIO_STARTED_BY_SCRIPT="0"
        return
    fi

    if [[ "${START_MINIO}" == "0" ]]; then
        die "MinIO is not reachable at ${CSE_S3_ENDPOINT}; set START_MINIO=1 or start object storage manually"
    fi

    require_command docker

    if [[ -z "${MINIO_CONTAINER_NAME}" ]]; then
        MINIO_CONTAINER_NAME="$(sanitize_container_name "gc-metrics-validation-minio-${PLAYGROUND_TAG}")"
    fi

    check_port "${MINIO_PORT}"
    check_port "${MINIO_CONSOLE_PORT}"

    docker run -d --rm \
        --name "${MINIO_CONTAINER_NAME}" \
        -p "${MINIO_PORT}:9000" \
        -p "${MINIO_CONSOLE_PORT}:9001" \
        -e "MINIO_ROOT_USER=${CSE_ACCESS_KEY}" \
        -e "MINIO_ROOT_PASSWORD=${CSE_SECRET_KEY}" \
        "${MINIO_IMAGE}" \
        server /data --console-address :9001 >/dev/null
    MINIO_STARTED_BY_SCRIPT="1"

    "${WAIT_HTTP_SCRIPT}" "${CSE_S3_ENDPOINT}/minio/health/ready" "MinIO" 60
}

stop_pid() {
    local pid="$1"

    [[ -n "${pid}" ]] || return
    kill -0 "${pid}" >/dev/null 2>&1 || return

    kill -TERM "${pid}" >/dev/null 2>&1 || true
    for _ in $(seq 1 15); do
        kill -0 "${pid}" >/dev/null 2>&1 || return
        sleep 1
    done

    kill -KILL "${pid}" >/dev/null 2>&1 || true
}

cleanup() {
    local status=$?

    trap - EXIT INT TERM

    stop_pid "${TIDB_KEYSPACE2_PID}"
    stop_pid "${PLAYGROUND_PID}"

    if [[ "${MINIO_STARTED_BY_SCRIPT}" == "1" && -n "${MINIO_CONTAINER_NAME}" ]]; then
        docker stop "${MINIO_CONTAINER_NAME}" >/dev/null 2>&1 || true
    fi

    exit "${status}"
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
    write_env_var "${tmp_file}" TIKV_WORKER_PORT "${TIKV_WORKER_PORT}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE1_PORT "${TIDB_KEYSPACE1_PORT}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE1_STATUS_PORT "${TIDB_KEYSPACE1_STATUS_PORT}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE2_PORT "${TIDB_KEYSPACE2_PORT}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE2_STATUS_PORT "${TIDB_KEYSPACE2_STATUS_PORT}"
    write_env_var "${tmp_file}" GRAFANA_PORT "${GRAFANA_PORT}"
    write_env_var "${tmp_file}" GRAFANA_URL "${GRAFANA_URL}"
    write_env_var "${tmp_file}" GRAFANA_DASHBOARD_URL "${GRAFANA_DASHBOARD_URL}"
    write_env_var "${tmp_file}" IMPORT_TIKV_DASHBOARD "${IMPORT_TIKV_DASHBOARD}"
    write_env_var "${tmp_file}" TIKV_DASHBOARD_FILE "${TIKV_DASHBOARD_FILE}"
    write_env_var "${tmp_file}" TIDB_BIN "${TIDB_BIN}"
    write_env_var "${tmp_file}" PD_BIN "${PD_BIN}"
    write_env_var "${tmp_file}" TIKV_BIN "${TIKV_BIN}"
    write_env_var "${tmp_file}" TIKV_WORKER_BIN "${TIKV_WORKER_BIN}"
    write_env_var "${tmp_file}" PD_DATA_DIR "${PD_DATA_DIR}"
    write_env_var "${tmp_file}" TIKV_DATA_DIR "${TIKV_DATA_DIR}"
    write_env_var "${tmp_file}" TIDB_SYSTEM_BOOTSTRAP_TEMP_DIR "${TIDB_SYSTEM_BOOTSTRAP_TEMP_DIR}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE1_TEMP_DIR "${TIDB_KEYSPACE1_TEMP_DIR}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE2_TEMP_DIR "${TIDB_KEYSPACE2_TEMP_DIR}"
    write_env_var "${tmp_file}" PD_LOG_FILE "${PD_LOG_FILE}"
    write_env_var "${tmp_file}" TIKV_LOG_FILE "${TIKV_LOG_FILE}"
    write_env_var "${tmp_file}" TIKV_WORKER_LOG_FILE "${TIKV_WORKER_LOG_FILE}"
    write_env_var "${tmp_file}" TIDB_SYSTEM_BOOTSTRAP_LOG_FILE "${TIDB_SYSTEM_BOOTSTRAP_LOG_FILE}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE1_LOG_FILE "${TIDB_KEYSPACE1_LOG_FILE}"
    write_env_var "${tmp_file}" TIDB_KEYSPACE2_LOG_FILE "${TIDB_KEYSPACE2_LOG_FILE}"
    write_env_var "${tmp_file}" PLAYGROUND_TAG "${PLAYGROUND_TAG}"
    write_env_var "${tmp_file}" PLAYGROUND_PID "${PLAYGROUND_PID}"
    write_env_var "${tmp_file}" PLAYGROUND_LOG_FILE "${PLAYGROUND_LOG_FILE}"
    write_env_var "${tmp_file}" MINIO_ENDPOINT "${CSE_S3_ENDPOINT}"
    write_env_var "${tmp_file}" MINIO_BUCKET "${CSE_BUCKET}"
    write_env_var "${tmp_file}" MINIO_CONTAINER_NAME "${MINIO_CONTAINER_NAME}"
    write_env_var "${tmp_file}" MINIO_STARTED_BY_SCRIPT "${MINIO_STARTED_BY_SCRIPT}"
    write_env_var "${tmp_file}" MINIO_CONSOLE_URL "${MINIO_CONSOLE_URL}"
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

start_playground() {
    env NEXT_GEN=1 nohup "${TIUP_BIN}" "playground:${TIUP_PLAYGROUND_VERSION}" \
        --mode tidb-x \
        --tag "${PLAYGROUND_TAG}" \
        --host 127.0.0.1 \
        --pd 1 \
        --kv 1 \
        --tikv.worker 1 \
        --db.system 1 \
        --db 1 \
        --pd.binpath "${PD_BIN}" \
        --kv.binpath "${TIKV_BIN}" \
        --tikv.worker.binpath "${TIKV_BIN}" \
        --db.binpath "${TIDB_BIN}" \
        --db.system.binpath "${TIDB_BIN}" \
        --pd.config "${CONFIG_DIR}/pd.toml" \
        --kv.config "${CONFIG_DIR}/tikv.toml" \
        --tikv.worker.config "${CONFIG_DIR}/tikv.toml" \
        --pd.port "${PD_CLIENT_PORT}" \
        --kv.port "${TIKV_PORT}" \
        --tikv.worker.port "${TIKV_WORKER_PORT}" \
        --db.system.port "${TIDB_SYSTEM_BOOTSTRAP_PORT}" \
        --db.port "${TIDB_KEYSPACE1_PORT}" \
        --grafana.port "${GRAFANA_PORT}" \
        --cse.s3_endpoint "${CSE_S3_ENDPOINT}" \
        --cse.bucket "${CSE_BUCKET}" \
        --cse.access_key "${CSE_ACCESS_KEY}" \
        --cse.secret_key "${CSE_SECRET_KEY}" \
        >"${PLAYGROUND_LOG_FILE}" 2>&1 </dev/null &
    PLAYGROUND_PID="$!"
}

start_tidb_keyspace2() {
    env NEXT_GEN=1 nohup "${TIDB_BIN}" \
        --store=tikv \
        --path="127.0.0.1:${PD_CLIENT_PORT}" \
        --host=127.0.0.1 \
        -P="${TIDB_KEYSPACE2_PORT}" \
        --status="${TIDB_KEYSPACE2_STATUS_PORT}" \
        --config="${CONFIG_DIR}/tidb-keyspace2.toml" \
        --temp-dir="${TIDB_KEYSPACE2_TEMP_DIR}" \
        --log-file="${TIDB_KEYSPACE2_LOG_FILE}" \
        >"${DATA_DIR}/tidb-keyspace2/stdout.log" 2>&1 </dev/null &
    TIDB_KEYSPACE2_PID="$!"
}

import_tikv_dashboard() {
    case "${IMPORT_TIKV_DASHBOARD}" in
    0)
        return
        ;;
    1)
        ;;
    *)
        die "IMPORT_TIKV_DASHBOARD must be 0 or 1: ${IMPORT_TIKV_DASHBOARD}"
        ;;
    esac

    GRAFANA_DASHBOARD_URL="$(
        "${IMPORT_TIKV_DASHBOARD_SCRIPT}" \
            --grafana-url "${GRAFANA_URL}" \
            --dashboard-file "${TIKV_DASHBOARD_FILE}" \
            --provisioned-dashboard-file "${DATA_DIR}/grafana/dashboards/tikv_details.json"
    )"
}

main() {
    TIKV_BIN="$(find_tikv_bin)"
    TIKV_WORKER_BIN="$(find_tikv_worker_bin)"
    if [[ -z "${TIKV_DASHBOARD_FILE}" ]]; then
        TIKV_DASHBOARD_FILE="${TIKV_REPO}/metrics/grafana/tikv_details.json"
    fi

    require_command "${TIUP_BIN}"
    require_command nohup
    require_command curl
    if [[ "${IMPORT_TIKV_DASHBOARD}" == "1" ]]; then
        require_command jq
    fi
    require_executable "TiDB" "${TIDB_BIN}"
    require_executable "PD" "${PD_BIN}"
    require_executable "TiKV" "${TIKV_BIN}"
    require_executable "TiKV worker" "${TIKV_WORKER_BIN}"
    require_next_gen "TiDB" "${TIDB_BIN}"
    require_next_gen "PD" "${PD_BIN}"
    require_cloud_storage_engine "${TIKV_BIN}"

    check_port "${PD_CLIENT_PORT}"
    check_port "${PD_PEER_PORT}"
    check_port "${TIKV_PORT}"
    check_port "${TIKV_STATUS_PORT}"
    check_port "${TIKV_WORKER_PORT}"
    check_port "${TIDB_SYSTEM_BOOTSTRAP_PORT}"
    check_port "${TIDB_SYSTEM_BOOTSTRAP_STATUS_PORT}"
    check_port "${TIDB_KEYSPACE1_PORT}"
    check_port "${TIDB_KEYSPACE1_STATUS_PORT}"
    check_port "${TIDB_KEYSPACE2_PORT}"
    check_port "${TIDB_KEYSPACE2_STATUS_PORT}"
    check_port "${GRAFANA_PORT}"

    mkdir -p "${OUTPUT_DIR}"
    CONFIG_DIR="${OUTPUT_DIR}/runtime/${PLAYGROUND_TAG}/config"
    mkdir -p "${CONFIG_DIR}"
    cp "${SCRIPT_DIR}/config/pd.toml" "${CONFIG_DIR}/pd.toml"
    render_tikv_config
    render_tidb_keyspace2_config

    trap cleanup EXIT INT TERM

    start_minio
    start_playground

    DATA_DIR="${TIUP_HOME:-${HOME}/.tiup}/data/${PLAYGROUND_TAG}"
    PD_DATA_DIR="${DATA_DIR}/pd-0/data"
    TIKV_DATA_DIR="${DATA_DIR}/tikv-0/data"
    TIDB_SYSTEM_BOOTSTRAP_TEMP_DIR="${DATA_DIR}/tidb-0/tmp"
    TIDB_KEYSPACE1_TEMP_DIR="${DATA_DIR}/tidb-1/tmp"
    TIDB_KEYSPACE2_TEMP_DIR="${DATA_DIR}/tidb-keyspace2/tmp"
    PD_LOG_FILE="${DATA_DIR}/pd-0/pd.log"
    TIKV_LOG_FILE="${DATA_DIR}/tikv-0/tikv.log"
    TIKV_WORKER_LOG_FILE="${DATA_DIR}/tikv-worker-0/tikv_worker.log"
    TIDB_SYSTEM_BOOTSTRAP_LOG_FILE="${DATA_DIR}/tidb-0/tidb.log"
    TIDB_KEYSPACE1_LOG_FILE="${DATA_DIR}/tidb-1/tidb.log"
    TIDB_KEYSPACE2_LOG_FILE="${DATA_DIR}/tidb-keyspace2/tidb.log"
    mkdir -p "${DATA_DIR}/tidb-keyspace2/tmp" "${DATA_DIR}/tidb-keyspace2" "${DATA_DIR}/logs"

    wait_port "PD" "${PD_CLIENT_PORT}"
    wait_port "TiKV status" "${TIKV_STATUS_PORT}"
    "${WAIT_MYSQL_SCRIPT}" 127.0.0.1 "${TIDB_SYSTEM_BOOTSTRAP_PORT}" "TiDB SYSTEM bootstrap" 120
    check_processes
    "${WAIT_MYSQL_SCRIPT}" 127.0.0.1 "${TIDB_KEYSPACE1_PORT}" "TiDB keyspace1 SQL" 120
    check_processes
    "${WAIT_HTTP_SCRIPT}" "${GRAFANA_URL}/api/health" "Grafana" 120
    check_processes
    import_tikv_dashboard
    check_processes

    start_tidb_keyspace2
    wait_port "TiDB keyspace2" "${TIDB_KEYSPACE2_PORT}"
    check_processes
    "${WAIT_MYSQL_SCRIPT}" 127.0.0.1 "${TIDB_KEYSPACE2_PORT}" "TiDB keyspace2 SQL" 120
    check_processes

    write_cluster_env

    printf 'Data dir:            %s\n' "${DATA_DIR}"
    printf 'Connect keyspace1:   mysql --comments --host 127.0.0.1 --port %s -u root\n' "${TIDB_KEYSPACE1_PORT}"
    printf 'Connect keyspace2:   mysql --comments --host 127.0.0.1 --port %s -u root\n' "${TIDB_KEYSPACE2_PORT}"
    printf 'TiKV metrics:        http://127.0.0.1:%s/metrics\n' "${TIKV_STATUS_PORT}"
    printf 'TiDB Dashboard:      http://127.0.0.1:%s/dashboard\n' "${PD_CLIENT_PORT}"
    printf 'Grafana:             %s\n' "${GRAFANA_URL}"
    if [[ -n "${GRAFANA_DASHBOARD_URL}" ]]; then
        printf 'TiKV Details:        %s\n' "${GRAFANA_DASHBOARD_URL}"
    fi
    printf 'MinIO:               %s\n' "${CSE_S3_ENDPOINT}"
    echo
    echo "Cluster env:         ${OUTPUT_DIR}/cluster.env"
    echo "Playground log:      ${PLAYGROUND_LOG_FILE}"

    if [[ "${DETACH}" == "1" ]]; then
        trap - EXIT INT TERM
        echo "Cluster is running in detached mode."
        return
    fi

    echo "Press Ctrl-C to stop the cluster."
    wait -n "${PLAYGROUND_PID}" "${TIDB_KEYSPACE2_PID}"
}

PLAYGROUND_LOG_FILE="${OUTPUT_DIR}/runtime/${PLAYGROUND_TAG}/playground.log"
mkdir -p "$(dirname "${PLAYGROUND_LOG_FILE}")"
main "$@"
