#!/usr/bin/env bash
#
# Exercise verify-metrics.py strict PD GC state checks with small fixtures.

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/gc-metrics-verify-fixture.XXXXXXXXXX")"

cleanup() {
    rm -rf "${WORK_DIR}"
}

trap cleanup EXIT

write_metrics() {
    local path="$1"

    cat >"${path}" <<'EOF'
tikv_keyspace_size_bytes{keyspace_name="keyspace1"} 262144
tikv_keyspace_size_bytes{keyspace_name="keyspace2"} 2097152
tikv_raftstore_keyspace_gc_safe_points{keyspace_name="keyspace2"} 222
tikv_gcworker_autogc_safe_point 111
EOF
}

write_states() {
    local path="$1"
    local small_gc_safe_point="$2"
    local large_gc_safe_point="$3"
    local include_large="$4"

    if [[ "${include_large}" == "1" ]]; then
        cat >"${path}" <<EOF
{"states":[{"keyspace_id":101,"txn_safe_point":${small_gc_safe_point},"gc_safe_point":${small_gc_safe_point}},{"keyspace_id":202,"txn_safe_point":${large_gc_safe_point},"gc_safe_point":${large_gc_safe_point}}]}
EOF
    else
        cat >"${path}" <<EOF
{"states":[{"keyspace_id":101,"txn_safe_point":${small_gc_safe_point},"gc_safe_point":${small_gc_safe_point}}]}
EOF
    fi
}

run_verify() {
    local report="$1"

    python3 "${SCRIPT_DIR}/verify-metrics.py" \
        --metrics "${WORK_DIR}/metrics.txt" \
        --pd-states "${WORK_DIR}/pd-gc-states.json" \
        --report "${report}" \
        --threshold-bytes 1048576 \
        --small-keyspace keyspace1 \
        --large-keyspace keyspace2 \
        --expected-large-gc-safe-point 222 \
        --small-keyspace-id 101 \
        --large-keyspace-id 202 \
        --expected-small-gc-safe-point 111 \
        --data-dir /tmp/gc-metrics-fixture-data
}

expect_failure() {
    local name="$1"

    if run_verify "${WORK_DIR}/${name}.json" >/dev/null 2>&1; then
        echo "expected ${name} to fail" >&2
        exit 1
    fi
}

expect_success() {
    local report="${WORK_DIR}/matching.json"

    run_verify "${report}"
    python3 -c 'import json, sys; report=json.load(open(sys.argv[1])); assert report["data_dir"] == "/tmp/gc-metrics-fixture-data"' "${report}"
}

expect_basic_compatibility_success() {
    local report="${WORK_DIR}/basic-compatibility.json"

    python3 "${SCRIPT_DIR}/verify-metrics.py" \
        --metrics "${WORK_DIR}/metrics.txt" \
        --pd-states "${WORK_DIR}/pd-gc-states.json" \
        --report "${report}" \
        --threshold-bytes 1048576 \
        --small-keyspace keyspace1 \
        --large-keyspace keyspace2 \
        --expected-large-gc-safe-point 222
}

expect_prometheus_safe_point_rounding_success() {
    local report="${WORK_DIR}/rounded-safe-point.json"
    local expected_safe_point="467555466948640769"
    local rounded_metric_value="467555466948640800"

    cat >"${WORK_DIR}/rounded-metrics.txt" <<EOF
tikv_keyspace_size_bytes{keyspace_name="keyspace1"} 262144
tikv_keyspace_size_bytes{keyspace_name="keyspace2"} 2097152
tikv_raftstore_keyspace_gc_safe_points{keyspace_name="keyspace2"} ${rounded_metric_value}
tikv_gcworker_autogc_safe_point 111
EOF
    write_states "${WORK_DIR}/rounded-states.json" 111 "${expected_safe_point}" 1

    python3 "${SCRIPT_DIR}/verify-metrics.py" \
        --metrics "${WORK_DIR}/rounded-metrics.txt" \
        --pd-states "${WORK_DIR}/rounded-states.json" \
        --report "${report}" \
        --threshold-bytes 1048576 \
        --small-keyspace keyspace1 \
        --large-keyspace keyspace2 \
        --expected-large-gc-safe-point "${expected_safe_point}" \
        --small-keyspace-id 101 \
        --large-keyspace-id 202 \
        --expected-small-gc-safe-point 111
}

expect_prometheus_safe_point_large_delta_failure() {
    local report="${WORK_DIR}/large-delta-safe-point.json"
    local expected_safe_point="467555466948640769"
    local wrong_metric_value="467555466949700000"

    cat >"${WORK_DIR}/large-delta-metrics.txt" <<EOF
tikv_keyspace_size_bytes{keyspace_name="keyspace1"} 262144
tikv_keyspace_size_bytes{keyspace_name="keyspace2"} 2097152
tikv_raftstore_keyspace_gc_safe_points{keyspace_name="keyspace2"} ${wrong_metric_value}
tikv_gcworker_autogc_safe_point 111
EOF
    write_states "${WORK_DIR}/large-delta-states.json" 111 "${expected_safe_point}" 1

    if python3 "${SCRIPT_DIR}/verify-metrics.py" \
        --metrics "${WORK_DIR}/large-delta-metrics.txt" \
        --pd-states "${WORK_DIR}/large-delta-states.json" \
        --report "${report}" \
        --threshold-bytes 1048576 \
        --small-keyspace keyspace1 \
        --large-keyspace keyspace2 \
        --expected-large-gc-safe-point "${expected_safe_point}" \
        --small-keyspace-id 101 \
        --large-keyspace-id 202 \
        --expected-small-gc-safe-point 111 >/dev/null 2>&1; then
        echo "expected large-delta safe point to fail" >&2
        exit 1
    fi
}

write_metrics "${WORK_DIR}/metrics.txt"

write_states "${WORK_DIR}/pd-gc-states.json" 111 222 0
expect_failure missing_large_keyspace

write_states "${WORK_DIR}/pd-gc-states.json" 0 222 1
expect_failure zero_small_gc_safe_point

write_states "${WORK_DIR}/pd-gc-states.json" 111 222 1
expect_success
expect_basic_compatibility_success
expect_prometheus_safe_point_rounding_success
expect_prometheus_safe_point_large_delta_failure
