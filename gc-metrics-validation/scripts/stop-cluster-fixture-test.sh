#!/usr/bin/env bash
#
# Exercise stop-cluster.sh against the playground-backed cluster.env contract.

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STOP_SCRIPT="${SCRIPT_DIR}/../stop-cluster.sh"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/gc-metrics-stop-fixture.XXXXXXXXXX")"
CLUSTER_ENV_FILE="${WORK_DIR}/cluster.env"
OUTPUT_FILE="${WORK_DIR}/output.txt"

cleanup() {
    rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

cat >"${CLUSTER_ENV_FILE}" <<'EOF'
DATA_DIR=$'/tmp/gc-metrics-validation-fixture'
PD_CLIENT_PORT=$'2379'
PD_PEER_PORT=$'2380'
PD_ADDR=$'127.0.0.1:2379'
PD_URL=$'http://127.0.0.1:2379'
TIKV_PORT=$'20160'
TIKV_STATUS_PORT=$'20180'
TIKV_METRICS_URL=$'http://127.0.0.1:20180/metrics'
TIDB_KEYSPACE1_PORT=$'4001'
TIDB_KEYSPACE1_STATUS_PORT=$'10081'
TIDB_KEYSPACE2_PORT=$'4002'
TIDB_KEYSPACE2_STATUS_PORT=$'10082'
TIDB_BIN=$'/path/to/tidb-server'
PD_BIN=$'/path/to/pd-server'
TIKV_BIN=$'/path/to/tikv-server'
PLAYGROUND_TAG=$'gc-metrics-validation-fixture'
PLAYGROUND_PID=$'999999'
PLAYGROUND_LOG_FILE=$'/tmp/gc-metrics-validation-fixture/logs/playground.log'
GRAFANA_PORT=$'3000'
GRAFANA_URL=$'http://127.0.0.1:3000'
GRAFANA_DASHBOARD_URL=$'http://127.0.0.1:3000/d/RDVQiEzZz/test-cluster-tikv-details'
IMPORT_TIKV_DASHBOARD=$'1'
TIKV_DASHBOARD_FILE=$'/path/to/metrics/grafana/tikv_details.json'
MINIO_CONTAINER_NAME=$'gc-metrics-validation-fixture-minio'
MINIO_STARTED_BY_SCRIPT=$'1'
TIDB_KEYSPACE2_PID=$'999998'
TIDB_KEYSPACE2_TEMP_DIR=$'/tmp/gc-metrics-validation-fixture/tidb/keyspace2/tmp'
TIDB_KEYSPACE2_LOG_FILE=$'/tmp/gc-metrics-validation-fixture/logs/tidb-keyspace2.log'
EOF

GC_METRICS_VALIDATION_STOP_DRY_RUN=1 \
    CLUSTER_ENV="${CLUSTER_ENV_FILE}" \
    "${STOP_SCRIPT}" >"${OUTPUT_FILE}"

grep -F "Stopping TiDB keyspace2 (999998) [dry-run]" "${OUTPUT_FILE}" >/dev/null
grep -F "Stopping tiup playground (999999) [dry-run]" "${OUTPUT_FILE}" >/dev/null
grep -F "Stopping MinIO container gc-metrics-validation-fixture-minio [dry-run]" "${OUTPUT_FILE}" >/dev/null

echo "stop cluster fixture contract passed"
