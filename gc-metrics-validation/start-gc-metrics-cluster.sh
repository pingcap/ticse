#!/usr/bin/env bash
#
# Start a local GC metrics validation cluster with two keyspace-bound TiDBs.

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUTPUT_DIR="${SCRIPT_DIR}/output"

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
TIDB_KEYSPACE1_PID=""
TIDB_KEYSPACE2_PID=""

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

    cat >"${tmp_file}" <<EOF
DATA_DIR=${DATA_DIR}
PD_CLIENT_PORT=${PD_CLIENT_PORT}
PD_PEER_PORT=${PD_PEER_PORT}
PD_ADDR=127.0.0.1:${PD_CLIENT_PORT}
PD_URL=http://127.0.0.1:${PD_CLIENT_PORT}
TIKV_PORT=${TIKV_PORT}
TIKV_STATUS_PORT=${TIKV_STATUS_PORT}
TIKV_METRICS_URL=http://127.0.0.1:${TIKV_STATUS_PORT}/metrics
TIDB_KEYSPACE1_PORT=${TIDB_KEYSPACE1_PORT}
TIDB_KEYSPACE1_STATUS_PORT=${TIDB_KEYSPACE1_STATUS_PORT}
TIDB_KEYSPACE2_PORT=${TIDB_KEYSPACE2_PORT}
TIDB_KEYSPACE2_STATUS_PORT=${TIDB_KEYSPACE2_STATUS_PORT}
PD_PID=${PD_PID}
TIKV_PID=${TIKV_PID}
TIDB_KEYSPACE1_PID=${TIDB_KEYSPACE1_PID}
TIDB_KEYSPACE2_PID=${TIDB_KEYSPACE2_PID}
EOF
    mv "${tmp_file}" "${env_file}"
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
        "${DATA_DIR}/tidb/keyspace1/tmp" \
        "${DATA_DIR}/tidb/keyspace2/tmp" \
        "${DATA_DIR}/logs" \
        "${DATA_DIR}/config" \
        "${OUTPUT_DIR}"

    cp "${SCRIPT_DIR}/config/pd.toml" "${DATA_DIR}/config/pd.toml"
    render_tikv_config

    trap cleanup EXIT INT TERM

    "${PD_BIN}" \
        --name=pd \
        --config="${DATA_DIR}/config/pd.toml" \
        --data-dir="${DATA_DIR}/pd/data" \
        --client-urls="http://127.0.0.1:${PD_CLIENT_PORT}" \
        --advertise-client-urls="http://127.0.0.1:${PD_CLIENT_PORT}" \
        --peer-urls="http://127.0.0.1:${PD_PEER_PORT}" \
        --advertise-peer-urls="http://127.0.0.1:${PD_PEER_PORT}" \
        --initial-cluster="pd=http://127.0.0.1:${PD_PEER_PORT}" \
        --force-new-cluster \
        --log-file="${DATA_DIR}/logs/pd.log" &
    PD_PID="$!"
    pids+=("${PD_PID}")
    wait_port "PD" "${PD_CLIENT_PORT}"

    "${TIKV_BIN}" \
        --config="${DATA_DIR}/config/tikv.toml" \
        --data-dir="${DATA_DIR}/tikv/data" \
        --addr="127.0.0.1:${TIKV_PORT}" \
        --advertise-addr="127.0.0.1:${TIKV_PORT}" \
        --status-addr="127.0.0.1:${TIKV_STATUS_PORT}" \
        --pd-endpoints="127.0.0.1:${PD_CLIENT_PORT}" \
        --log-file="${DATA_DIR}/logs/tikv.log" &
    TIKV_PID="$!"
    pids+=("${TIKV_PID}")
    wait_port "TiKV status" "${TIKV_STATUS_PORT}"

    NEXT_GEN=1 "${TIDB_BIN}" \
        --store=tikv \
        --path="127.0.0.1:${PD_CLIENT_PORT}" \
        --host=127.0.0.1 \
        -P="${TIDB_KEYSPACE1_PORT}" \
        --status="${TIDB_KEYSPACE1_STATUS_PORT}" \
        --keyspace-name=keyspace1 \
        --tidb-service-scope=dxf_service \
        --temp-dir="${DATA_DIR}/tidb/keyspace1/tmp" \
        --log-file="${DATA_DIR}/logs/tidb-keyspace1.log" &
    TIDB_KEYSPACE1_PID="$!"
    pids+=("${TIDB_KEYSPACE1_PID}")
    wait_port "TiDB keyspace1" "${TIDB_KEYSPACE1_PORT}"

    NEXT_GEN=1 "${TIDB_BIN}" \
        --store=tikv \
        --path="127.0.0.1:${PD_CLIENT_PORT}" \
        --host=127.0.0.1 \
        -P="${TIDB_KEYSPACE2_PORT}" \
        --status="${TIDB_KEYSPACE2_STATUS_PORT}" \
        --keyspace-name=keyspace2 \
        --tidb-service-scope=dxf_service \
        --temp-dir="${DATA_DIR}/tidb/keyspace2/tmp" \
        --log-file="${DATA_DIR}/logs/tidb-keyspace2.log" &
    TIDB_KEYSPACE2_PID="$!"
    pids+=("${TIDB_KEYSPACE2_PID}")
    wait_port "TiDB keyspace2" "${TIDB_KEYSPACE2_PORT}"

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
