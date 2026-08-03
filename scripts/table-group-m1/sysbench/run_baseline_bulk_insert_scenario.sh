#!/usr/bin/env bash
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

set -euo pipefail

readonly CONTROL_HOST="${CONTROL_HOST:-i4i-test-4}"
readonly BASELINE_ROOT="${BASELINE_ROOT:-/mnt/nvme/table-group-m1-compare/baseline}"
readonly SYSBENCH_BINARY="${SYSBENCH_BINARY:-/mnt/nvme/src/sysbench-v1.0.20/src/sysbench}"
readonly RESTART_SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/restart_baseline_cluster.sh"

if [[ $# != 1 ]]; then
  echo "usage: $0 THREADS" >&2
  exit 2
fi

readonly threads=$1
case "${threads}" in
  16 | 32) ;;
  *)
    echo "threads must be exactly 16 or 32" >&2
    exit 2
    ;;
esac

readonly stamp="$(date -u +%Y%m%dT%H%M%SZ)"
readonly database="sbtest_bulk_baseline_t${threads}_$(date -u +%Y%m%d%H%M%S)"
readonly unit="tg-m1-sb-baseline-bulk-insert-t${threads}-${stamp}"
readonly control_dir="${BASELINE_ROOT}/evidence/control-bulk-insert-t${threads}-${stamp}"
readonly runner_log="${control_dir}/runner.log"
readonly prepare_dir="${control_dir}/empty-dataset"

bash "${RESTART_SCRIPT}"
ssh "${CONTROL_HOST}" env \
  BASELINE_ROOT="${BASELINE_ROOT}" \
  SYSBENCH_BINARY="${SYSBENCH_BINARY}" \
  DATABASE="${database}" \
  PREPARE_DIR="${prepare_dir}" \
  bash -s <<'REMOTE'
set -euo pipefail

mkdir -p "${PREPARE_DIR}"
printf 'CREATE DATABASE `%s`\n' "${DATABASE}" > "${PREPARE_DIR}/create-database.sql"
mariadb --protocol=tcp -h127.0.0.1 -P6000 -uroot \
  -e "CREATE DATABASE \`${DATABASE}\`" \
  > "${PREPARE_DIR}/create-database.raw" 2>&1

cd "${BASELINE_ROOT}/harness"
/usr/bin/time -p -o "${PREPARE_DIR}/prepare-ddl.time" \
  "${SYSBENCH_BINARY}" prepare.lua \
  --db-driver=mysql --mysql-host=127.0.0.1 --mysql-port=6000 \
  --mysql-user=root --mysql-password= --mysql-db="${DATABASE}" --mysql-ssl=off \
  --threads=1 --tables=32 --table_size=10000000 \
  --table_group_routing=off prepare_ddl \
  > "${PREPARE_DIR}/prepare-ddl.raw" 2>&1

read -r table_count row_count < <(
  mariadb --protocol=tcp -h127.0.0.1 -P6000 -uroot -Nse \
    "SELECT COUNT(*), COALESCE(SUM(TABLE_ROWS), 0) FROM information_schema.tables WHERE table_schema='${DATABASE}' AND table_name LIKE 'sbtest%'"
)
[[ "${table_count}" == 32 ]]
[[ "${row_count}" == 0 ]]
jq -n \
  --arg database "${DATABASE}" \
  --argjson tables "${table_count}" \
  --argjson rows "${row_count}" \
  '{database:$database,tables:$tables,rows:$rows,result:"passed"}' \
  > "${PREPARE_DIR}/empty-dataset.json"
REMOTE

remote_command=(
  sudo systemd-run
  "--unit=${unit}"
  "--description=nightly-baseline-bulk-insert-t${threads}"
  --property=User=ec2-user
  --property=Group=ec2-user
  --property=LimitNOFILE=1048576
  "--property=WorkingDirectory=${BASELINE_ROOT}/harness"
  "--property=StandardOutput=append:${runner_log}"
  "--property=StandardError=append:${runner_log}"
  /usr/bin/python3
  "${BASELINE_ROOT}/harness/sysbench_runner.py"
  --topology baseline
  --sysbench-binary "${SYSBENCH_BINARY}"
  --harness-dir "${BASELINE_ROOT}/harness"
  --evidence-root "${BASELINE_ROOT}/evidence/bulk-insert"
  --mysql-host 127.0.0.1
  --mysql-port 6000
  --mysql-db "${database}"
  --routing off
  --pd-config-url http://127.0.0.1:2379/pd/api/v1/config
  --workload bulk_insert.lua
  --threads "${threads}"
  --profile-endpoint tidb1=http://172.31.37.44:2380
  --profile-endpoint tidb2=http://172.31.40.73:2380
  --profile-endpoint tidb3=http://172.31.35.208:2380
  --snapshot-endpoint tikv1-metrics=http://172.31.37.44:20180/metrics
  --snapshot-endpoint tikv2-metrics=http://172.31.40.73:20180/metrics
  --snapshot-endpoint tikv3-metrics=http://172.31.35.208:20180/metrics
  --snapshot-endpoint tidb1-status=http://172.31.37.44:2380/status
  --snapshot-endpoint tidb2-status=http://172.31.40.73:2380/status
  --snapshot-endpoint tidb3-status=http://172.31.35.208:2380/status
  --snapshot-endpoint pd-stores=http://127.0.0.1:2379/pd/api/v1/stores
  --snapshot-endpoint pd-pending=http://127.0.0.1:2379/pd/api/v1/regions/check/pending-peer
  --snapshot-endpoint pd-missing=http://127.0.0.1:2379/pd/api/v1/regions/check/miss-peer
  --snapshot-endpoint pd-down=http://127.0.0.1:2379/pd/api/v1/regions/check/down-peer
  --snapshot-endpoint tiproxy-health=http://127.0.0.1:3080/api/debug/health
  --snapshot-endpoint pd-regions=http://127.0.0.1:2379/pd/api/v1/regions
)
ssh "${CONTROL_HOST}" "${remote_command[@]}"

while true; do
  state=$(ssh "${CONTROL_HOST}" \
    "systemctl show ${unit}.service --value --property=ActiveState")
  case "${state}" in
    active | activating | deactivating) sleep 10 ;;
    *) break ;;
  esac
done

result=$(ssh "${CONTROL_HOST}" \
  "systemctl show ${unit}.service --value --property=Result")
if [[ "${result}" != success ]]; then
  ssh "${CONTROL_HOST}" "tail -80 ${runner_log}" >&2
  echo "baseline bulk_insert failed: unit=${unit} result=${result}" >&2
  exit 1
fi

ssh "${CONTROL_HOST}" "tail -20 ${runner_log}"
echo "baseline bulk_insert passed: unit=${unit} database=${database} log=${runner_log}"
