#!/usr/bin/env bash
#
# Run the default GC metrics validation flow end to end.

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUTPUT_DIR="${SCRIPT_DIR}/output"
START_SCRIPT="${SCRIPT_DIR}/start-gc-metrics-cluster.sh"
STOP_SCRIPT="${SCRIPT_DIR}/stop-cluster.sh"
LOAD_SCRIPT="${SCRIPT_DIR}/scripts/load-keyspace.sh"
SCRAPE_SCRIPT="${SCRIPT_DIR}/scripts/scrape-metrics.sh"
VERIFY_SCRIPT="${SCRIPT_DIR}/scripts/verify-metrics.py"

TIDB_BIN="${TIDB_BIN:-${HOME}/dev/pingcap/tidb/bin/tidb-server}"
PD_BIN="${PD_BIN:-${HOME}/dev/pingcap/pd/bin/pd-server}"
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
SMALL_BYTES="${SMALL_BYTES:-262144}"
LARGE_BYTES="${LARGE_BYTES:-2097152}"
ROW_PAYLOAD_BYTES="${ROW_PAYLOAD_BYTES:-8192}"

KEEP_CLUSTER="${KEEP_CLUSTER:-0}"
INCLUDE_STALE_CLEANUP="${INCLUDE_STALE_CLEANUP:-0}"
ALLOW_UNKNOWN_KEYSPACE_LABEL="${ALLOW_UNKNOWN_KEYSPACE_LABEL:-0}"
DATA_DIR="${DATA_DIR:-}"

cluster_started=0

die() {
    echo "Error: $*" >&2
    exit 1
}

print_failure_artifacts() {
    local cluster_env="${OUTPUT_DIR}/cluster.env"

    if [[ -f "${cluster_env}" ]]; then
        # shellcheck source=/dev/null
        source "${cluster_env}" || true
    fi

    cat >&2 <<EOF
Validation failed. Inspect:
  gc-metrics-validation/output/metrics.txt
  gc-metrics-validation/output/report.json
EOF
    if [[ -n "${DATA_DIR:-}" ]]; then
        echo "  ${DATA_DIR}" >&2
    else
        echo '  ${DATA_DIR}' >&2
    fi
    if [[ -n "${PLAYGROUND_LOG_FILE:-}" ]]; then
        echo "  ${PLAYGROUND_LOG_FILE}" >&2
    fi
}

cleanup_on_exit() {
    local status=$?

    trap - EXIT INT TERM

    if [[ "${cluster_started}" == "1" ]]; then
        if [[ "${KEEP_CLUSTER}" == "1" ]]; then
            echo "Cluster retained. Stop it with:"
            echo "  ${STOP_SCRIPT}"
        else
            "${STOP_SCRIPT}" || true
        fi
    fi

    if [[ "${status}" -ne 0 ]]; then
        print_failure_artifacts
    fi

    exit "${status}"
}

require_non_negative_integer() {
    local name="$1"
    local value="$2"

    [[ "${value}" =~ ^[0-9]+$ ]] || die "${name} must be a non-negative integer: ${value}"
}

threshold_to_bytes() {
    local value="$1"
    local number
    local unit
    local multiplier

    if ! [[ "${value}" =~ ^([0-9]+)(B|KiB|MiB|GiB)?$ ]]; then
        die "GC_METRICS_THRESHOLD must be an integer byte value or use B, KiB, MiB, or GiB: ${value}"
    fi

    number="${BASH_REMATCH[1]}"
    unit="${BASH_REMATCH[2]:-B}"
    case "${unit}" in
    B)
        multiplier=1
        ;;
    KiB)
        multiplier=1024
        ;;
    MiB)
        multiplier=$((1024 * 1024))
        ;;
    GiB)
        multiplier=$((1024 * 1024 * 1024))
        ;;
    *)
        die "unsupported threshold unit: ${unit}"
        ;;
    esac

    echo $((number * multiplier))
}

json_number_field() {
    local field="$1"

    python3 -c 'import json, sys; print(json.load(sys.stdin)[sys.argv[1]])' "${field}"
}

pd_gcctl() {
    (cd "${SCRIPT_DIR}" && go run ./cmd/pd-gcctl "$@")
}

clear_stale_artifacts() {
    rm -f \
        "${OUTPUT_DIR}/metrics.txt" \
        "${OUTPUT_DIR}/report.json" \
        "${OUTPUT_DIR}/pd-gc-states.json" \
        "${OUTPUT_DIR}/advance-keyspace1.json" \
        "${OUTPUT_DIR}/advance-keyspace2.json" \
        "${OUTPUT_DIR}/mysql-keyspace1.log" \
        "${OUTPUT_DIR}/mysql-keyspace2.log"
}

run_verifier() {
    local threshold_bytes="$1"
    local small_keyspace_id="$2"
    local large_keyspace_id="$3"
    local expected_small_gc_safe_point="$4"
    local expected_large_gc_safe_point="$5"
    local allow_unknown_args=()

    if [[ "${ALLOW_UNKNOWN_KEYSPACE_LABEL}" == "1" ]]; then
        allow_unknown_args+=(--allow-unknown-keyspace-label)
    fi

    python3 "${VERIFY_SCRIPT}" \
        --metrics "${OUTPUT_DIR}/metrics.txt" \
        --pd-states "${OUTPUT_DIR}/pd-gc-states.json" \
        --report "${OUTPUT_DIR}/report.json" \
        --threshold-bytes "${threshold_bytes}" \
        --small-keyspace keyspace1 \
        --large-keyspace keyspace2 \
        --expected-large-gc-safe-point "${expected_large_gc_safe_point}" \
        --small-keyspace-id "${small_keyspace_id}" \
        --large-keyspace-id "${large_keyspace_id}" \
        --expected-small-gc-safe-point "${expected_small_gc_safe_point}" \
        --data-dir "${DATA_DIR}" \
        "${allow_unknown_args[@]}"
}

poll_metrics_until_verified() {
    local threshold_bytes="$1"
    local small_keyspace_id="$2"
    local large_keyspace_id="$3"
    local expected_small_gc_safe_point="$4"
    local expected_large_gc_safe_point="$5"
    local deadline
    local scrape_status
    local verify_status
    local last_status

    deadline=$((SECONDS + 60))
    last_status=1
    while ((SECONDS <= deadline)); do
        set +e
        "${SCRAPE_SCRIPT}" "${TIKV_METRICS_URL}" "${OUTPUT_DIR}/metrics.txt"
        scrape_status=$?
        set -e

        if [[ "${scrape_status}" -ne 0 ]]; then
            echo "Warning: failed to scrape TiKV metrics; retrying until timeout." >&2
            last_status="${scrape_status}"
            sleep 2
            continue
        fi

        set +e
        run_verifier \
            "${threshold_bytes}" \
            "${small_keyspace_id}" \
            "${large_keyspace_id}" \
            "${expected_small_gc_safe_point}" \
            "${expected_large_gc_safe_point}"
        verify_status=$?
        set -e

        if [[ "${verify_status}" -eq 0 ]]; then
            return 0
        fi

        echo "Warning: metrics verification is not ready yet; retrying until timeout." >&2
        last_status="${verify_status}"
        sleep 2
    done

    return "${last_status}"
}

main() {
    local threshold_bytes
    local keyspace1_id_json
    local keyspace2_id_json
    local keyspace1_id
    local keyspace2_id
    local advance_keyspace1_json
    local advance_keyspace2_json
    local expected_small_gc_safe_point
    local expected_large_gc_safe_point

    require_non_negative_integer "SMALL_BYTES" "${SMALL_BYTES}"
    require_non_negative_integer "LARGE_BYTES" "${LARGE_BYTES}"
    require_non_negative_integer "ROW_PAYLOAD_BYTES" "${ROW_PAYLOAD_BYTES}"
    threshold_bytes="$(threshold_to_bytes "${GC_METRICS_THRESHOLD}")"

    if [[ "${KEEP_CLUSTER}" != "0" && "${KEEP_CLUSTER}" != "1" ]]; then
        die "KEEP_CLUSTER must be 0 or 1: ${KEEP_CLUSTER}"
    fi
    if [[ "${INCLUDE_STALE_CLEANUP}" != "0" ]]; then
        die "INCLUDE_STALE_CLEANUP is not implemented by the default validation flow"
    fi
    if [[ "${ALLOW_UNKNOWN_KEYSPACE_LABEL}" != "0" && "${ALLOW_UNKNOWN_KEYSPACE_LABEL}" != "1" ]]; then
        die "ALLOW_UNKNOWN_KEYSPACE_LABEL must be 0 or 1: ${ALLOW_UNKNOWN_KEYSPACE_LABEL}"
    fi

    mkdir -p "${OUTPUT_DIR}"
    clear_stale_artifacts
    trap cleanup_on_exit EXIT INT TERM

    echo "Starting GC metrics validation cluster..."
    DETACH=1 \
        TIDB_BIN="${TIDB_BIN}" \
        PD_BIN="${PD_BIN}" \
        TIKV_BIN="${TIKV_BIN}" \
        PD_CLIENT_PORT="${PD_CLIENT_PORT}" \
        PD_PEER_PORT="${PD_PEER_PORT}" \
        TIKV_PORT="${TIKV_PORT}" \
        TIKV_STATUS_PORT="${TIKV_STATUS_PORT}" \
        TIDB_KEYSPACE1_PORT="${TIDB_KEYSPACE1_PORT}" \
        TIDB_KEYSPACE1_STATUS_PORT="${TIDB_KEYSPACE1_STATUS_PORT}" \
        TIDB_KEYSPACE2_PORT="${TIDB_KEYSPACE2_PORT}" \
        TIDB_KEYSPACE2_STATUS_PORT="${TIDB_KEYSPACE2_STATUS_PORT}" \
        GC_METRICS_THRESHOLD="${GC_METRICS_THRESHOLD}" \
        DATA_DIR="${DATA_DIR}" \
        "${START_SCRIPT}"
    cluster_started=1

    # shellcheck source=/dev/null
    source "${OUTPUT_DIR}/cluster.env"

    echo "Resolving keyspace IDs..."
    keyspace1_id_json="$(pd_gcctl --pd "${PD_ADDR}" keyspace-id --name keyspace1)"
    keyspace2_id_json="$(pd_gcctl --pd "${PD_ADDR}" keyspace-id --name keyspace2)"
    keyspace1_id="$(json_number_field id <<<"${keyspace1_id_json}")"
    keyspace2_id="$(json_number_field id <<<"${keyspace2_id_json}")"

    echo "Loading keyspace1 (${SMALL_BYTES} bytes)..."
    ROW_PAYLOAD_BYTES="${ROW_PAYLOAD_BYTES}" \
        "${LOAD_SCRIPT}" --host 127.0.0.1 --port "${TIDB_KEYSPACE1_PORT}" --bytes "${SMALL_BYTES}" --tag keyspace1

    echo "Loading keyspace2 (${LARGE_BYTES} bytes)..."
    ROW_PAYLOAD_BYTES="${ROW_PAYLOAD_BYTES}" \
        "${LOAD_SCRIPT}" --host 127.0.0.1 --port "${TIDB_KEYSPACE2_PORT}" --bytes "${LARGE_BYTES}" --tag keyspace2

    echo "Advancing PD GC safe points..."
    advance_keyspace1_json="$(pd_gcctl --pd "${PD_ADDR}" advance --keyspace-id "${keyspace1_id}" --safe-point auto)"
    echo "${advance_keyspace1_json}" >"${OUTPUT_DIR}/advance-keyspace1.json"
    expected_small_gc_safe_point="$(json_number_field new_gc_safe_point <<<"${advance_keyspace1_json}")"
    advance_keyspace2_json="$(pd_gcctl --pd "${PD_ADDR}" advance --keyspace-id "${keyspace2_id}" --safe-point auto)"
    echo "${advance_keyspace2_json}" >"${OUTPUT_DIR}/advance-keyspace2.json"
    expected_large_gc_safe_point="$(json_number_field new_gc_safe_point <<<"${advance_keyspace2_json}")"

    pd_gcctl --pd "${PD_ADDR}" states >"${OUTPUT_DIR}/pd-gc-states.json"

    echo "Polling metrics for up to 60s..."
    poll_metrics_until_verified \
        "${threshold_bytes}" \
        "${keyspace1_id}" \
        "${keyspace2_id}" \
        "${expected_small_gc_safe_point}" \
        "${expected_large_gc_safe_point}"

    echo "Validation passed. Report: ${OUTPUT_DIR}/report.json"
}

main "$@"
