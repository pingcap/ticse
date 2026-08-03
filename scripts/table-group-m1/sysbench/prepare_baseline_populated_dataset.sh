#!/usr/bin/env bash
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

set -euo pipefail

readonly CONTROL_HOST="${CONTROL_HOST:-i4i-test-4}"
readonly BASELINE_ROOT="${BASELINE_ROOT:-/mnt/nvme/table-group-m1-compare/baseline}"
readonly SYSBENCH_BINARY="${SYSBENCH_BINARY:-/mnt/nvme/src/sysbench-v1.0.20/src/sysbench}"
readonly HARNESS_DIR="${HARNESS_DIR:-${BASELINE_ROOT}/harness}"
readonly DATABASE="${DATABASE:-sbtest_baseline}"
readonly TABLES="${TABLES:-32}"
readonly TABLE_SIZE="${TABLE_SIZE:-10000000}"
readonly THREADS="${THREADS:-32}"
readonly PD_URL="${PD_URL:-http://127.0.0.1:2379}"

if [[ "${REMOTE_EXECUTION:-0}" != 1 ]]; then
  ssh "${CONTROL_HOST}" env \
    REMOTE_EXECUTION=1 \
    BASELINE_ROOT="${BASELINE_ROOT}" \
    SYSBENCH_BINARY="${SYSBENCH_BINARY}" \
    HARNESS_DIR="${HARNESS_DIR}" \
    DATABASE="${DATABASE}" \
    TABLES="${TABLES}" \
    TABLE_SIZE="${TABLE_SIZE}" \
    THREADS="${THREADS}" \
    PD_URL="${PD_URL}" \
    bash -s < "$0"
  exit
fi

[[ "${TABLES}" == 32 ]] || { echo "TABLES must be 32" >&2; exit 2; }
[[ "${TABLE_SIZE}" == 10000000 ]] || { echo "TABLE_SIZE must be 10000000" >&2; exit 2; }
[[ "${THREADS}" == 32 ]] || { echo "THREADS must be 32" >&2; exit 2; }
[[ "${DATABASE}" == sbtest_baseline ]] || {
  echo "DATABASE must be sbtest_baseline" >&2
  exit 2
}

readonly stamp="$(date -u +%Y%m%dT%H%M%SZ)"
readonly evidence="${BASELINE_ROOT}/evidence/sysbench/prepare-${stamp}"
readonly data_unit="tg-m1-sb-baseline-prepare-data-${stamp}"
mkdir -p "${evidence}"

wait_for_healthy_regions() {
  for _ in $(seq 1 180); do
    local stores pending missing down operators
    stores=$(curl -fsS "${PD_URL}/pd/api/v1/stores" | jq '[.stores[] | select(.store.state_name == "Up")] | length')
    pending=$(curl -fsS "${PD_URL}/pd/api/v1/regions/check/pending-peer" | jq '.count // (.regions | length)')
    missing=$(curl -fsS "${PD_URL}/pd/api/v1/regions/check/miss-peer" | jq '.count // (.regions | length)')
    down=$(curl -fsS "${PD_URL}/pd/api/v1/regions/check/down-peer" | jq '.count // (.regions | length)')
    operators=$(curl -fsS "${PD_URL}/pd/api/v1/operators" | jq 'length')
    if [[ "${stores}" == 3 && "${pending}" == 0 && "${missing}" == 0 &&
      "${down}" == 0 && "${operators}" == 0 ]]; then
      return 0
    fi
    sleep 1
  done
  echo "baseline region health did not converge" >&2
  return 1
}

enable_prepare_schedulers() {
  local key value
  while IFS== read -r key value; do
    curl -fsS -X POST -H 'Content-Type: application/json' \
      --data "{\"${key}\":${value}}" \
      "${PD_URL}/pd/api/v1/config" >/dev/null
  done <<'LIMITS'
leader-schedule-limit=4
region-schedule-limit=2048
hot-region-schedule-limit=4
merge-schedule-limit=8
LIMITS
}

date -u +%FT%TZ > "${evidence}/started_at"
cd "${HARNESS_DIR}"
enable_prepare_schedulers
printf '%s\n' \
  "${SYSBENCH_BINARY} prepare.lua --db-driver=mysql --mysql-host=127.0.0.1" \
  "--mysql-port=6000 --mysql-user=root --mysql-db=${DATABASE}" \
  "--threads=${THREADS} --tables=${TABLES} --table_size=${TABLE_SIZE}" \
  "--table_group_routing=off prepare_data" > "${evidence}/prepare-data.command"

/usr/bin/time -p -o "${evidence}/create-database.time" \
  mariadb --protocol=tcp -h127.0.0.1 -P6000 -uroot \
  -e "CREATE DATABASE ${DATABASE}" \
  > "${evidence}/create-database.raw" 2>&1

/usr/bin/time -p -o "${evidence}/prepare-ddl.time" \
  "${SYSBENCH_BINARY}" prepare.lua \
  --db-driver=mysql --mysql-host=127.0.0.1 --mysql-port=6000 \
  --mysql-user=root --mysql-password= --mysql-db="${DATABASE}" --mysql-ssl=off \
  --threads=1 --tables="${TABLES}" --table_size="${TABLE_SIZE}" \
  --table_group_routing=off prepare_ddl \
  > "${evidence}/prepare-ddl.raw" 2>&1

# Finish the normal nightly TiKV split layout before concurrent row loading.
# This removes load-time split races without changing measured workload SQL.
{
  for table_num in $(seq 1 "${TABLES}"); do
    printf 'SPLIT TABLE sbtest%d BETWEEN (0) AND (%d) REGIONS 8;\n' \
      "${table_num}" "$((TABLE_SIZE + 1))"
    printf 'SPLIT TABLE sbtest%d INDEX k_%d BETWEEN (0) AND (%d) REGIONS 8;\n' \
      "${table_num}" "${table_num}" "$((TABLE_SIZE + 1))"
  done
} | /usr/bin/time -p -o "${evidence}/presplit.time" \
  mariadb --protocol=tcp -h127.0.0.1 -P6000 -uroot "${DATABASE}" \
  > "${evidence}/presplit.raw" 2>&1

wait_for_healthy_regions
curl -fsS "${PD_URL}/pd/api/v1/stores" > "${evidence}/pd.stores.before.json"
curl -fsS "${PD_URL}/pd/api/v1/regions" > "${evidence}/pd.regions.before.json"

sudo systemd-run --unit="${data_unit}" \
  --description="nightly baseline Sysbench 32 tables x 10M pre-split" \
  --property=User=ec2-user --property=Group=ec2-user \
  --property=LimitNOFILE=1048576 --property=WorkingDirectory="${HARNESS_DIR}" \
  --property=TimeoutStopSec=30 \
  --property=StandardOutput=append:"${evidence}/prepare-data.raw" \
  --property=StandardError=append:"${evidence}/prepare-data.raw" \
  /usr/bin/time -p -o "${evidence}/prepare-data.time" \
  "${SYSBENCH_BINARY}" prepare.lua \
  --db-driver=mysql --mysql-host=127.0.0.1 --mysql-port=6000 \
  --mysql-user=root --mysql-password= --mysql-db="${DATABASE}" --mysql-ssl=off \
  --threads="${THREADS}" --tables="${TABLES}" --table_size="${TABLE_SIZE}" \
  --table_group_routing=off prepare_data

while [[ "$(systemctl show "${data_unit}.service" --value --property=ActiveState)" \
  =~ ^(active|activating|deactivating)$ ]]; do
  sleep 10
done

result=$(systemctl show "${data_unit}.service" --value --property=Result)
[[ "${result}" == success ]] || {
  echo "baseline prepare failed: ${data_unit} result=${result}" >&2
  exit 1
}
fatal_lines=$(grep -Eic 'fatal|panic' "${evidence}/prepare-data.raw" || true)
[[ "${fatal_lines}" == 0 ]] || {
  echo "baseline prepare emitted ${fatal_lines} fatal lines" >&2
  exit 1
}

wait_for_healthy_regions
curl -fsS "${PD_URL}/pd/api/v1/stores" > "${evidence}/pd.stores.after.json"
curl -fsS "${PD_URL}/pd/api/v1/regions" > "${evidence}/pd.regions.after.json"
date -u +%FT%TZ > "${evidence}/ended_at"
create_seconds=$(awk '$1 == "real" {print $2}' "${evidence}/create-database.time")
ddl_seconds=$(awk '$1 == "real" {print $2}' "${evidence}/prepare-ddl.time")
presplit_seconds=$(awk '$1 == "real" {print $2}' "${evidence}/presplit.time")
load_seconds=$(awk '$1 == "real" {print $2}' "${evidence}/prepare-data.time")
total_seconds=$(awk -v create="${create_seconds}" -v ddl="${ddl_seconds}" \
  -v presplit="${presplit_seconds}" -v load_s="${load_seconds}" \
  'BEGIN {printf "%.6f", create + ddl + presplit + load_s}')
region_count_before=$(jq '.count' "${evidence}/pd.regions.before.json")
region_count_after=$(jq '.count' "${evidence}/pd.regions.after.json")
jq -n \
  --arg started_at "$(<"${evidence}/started_at")" \
  --arg ended_at "$(<"${evidence}/ended_at")" \
  --argjson create_seconds "${create_seconds}" \
  --argjson ddl_seconds "${ddl_seconds}" \
  --argjson presplit_seconds "${presplit_seconds}" \
  --argjson load_seconds "${load_seconds}" \
  --argjson total_seconds "${total_seconds}" \
  --argjson region_count_before "${region_count_before}" \
  --argjson region_count_after "${region_count_after}" \
  --argjson fatal_lines "${fatal_lines}" \
  '{
    schema_version: "1.0",
    topology: {pd: 1, tiproxy: 1, tidb: 3, tikv: 3, replicas: 3},
    distribution: "tiup-playground-nightly",
    tables: 32,
    rows_per_table: 10000000,
    threads: 32,
    create_database_seconds: $create_seconds,
    ddl_seconds: $ddl_seconds,
    presplit_seconds: $presplit_seconds,
    row_load_seconds: $load_seconds,
    logical_prepare_seconds: $total_seconds,
    region_count_before_load: $region_count_before,
    region_count_after_load: $region_count_after,
    fatal_lines: $fatal_lines,
    started_at: $started_at,
    ended_at: $ended_at,
    result: "passed"
  }' > "${evidence}/prepare-summary.json"
echo "baseline prepare passed: ${evidence}"
