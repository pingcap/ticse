#!/usr/bin/env bash
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

set -euo pipefail

readonly CONTROL_HOST="${CONTROL_HOST:-i4i-test-4}"
readonly BASELINE_ROOT="${BASELINE_ROOT:-/mnt/nvme/table-group-m1-compare/baseline}"
readonly RESTART_SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/restart_baseline_cluster.sh"

if [[ $# != 2 ]]; then
  echo "usage: $0 WORKLOAD THREADS" >&2
  exit 2
fi

readonly workload=$1
readonly threads=$2
case "${workload}" in
  oltp_read_write.lua | oltp_read_only.lua | oltp_write_only.lua | \
    oltp_point_select.lua | select_random_points.lua | \
    select_random_ranges.lua | oltp_insert.lua | oltp_update_index.lua | \
    oltp_update_non_index.lua) ;;
  *)
    echo "unsupported populated workload: ${workload}" >&2
    exit 2
    ;;
esac
case "${threads}" in
  16 | 32) ;;
  *)
    echo "threads must be exactly 16 or 32" >&2
    exit 2
    ;;
esac

readonly stamp="$(date -u +%Y%m%dT%H%M%SZ)"
readonly stem="${workload%.lua}"
readonly unit="tg-m1-sb-baseline-${stem//_/-}-t${threads}-${stamp}"
readonly control_dir="${BASELINE_ROOT}/evidence/control-${stem}-t${threads}-${stamp}"
readonly runner_log="${control_dir}/runner.log"

bash "${RESTART_SCRIPT}"
ssh "${CONTROL_HOST}" mkdir -p "${control_dir}"

remote_command=(
  sudo systemd-run
  "--unit=${unit}"
  "--description=nightly-baseline-${stem}-t${threads}"
  --property=User=ec2-user
  --property=Group=ec2-user
  --property=LimitNOFILE=1048576
  "--property=WorkingDirectory=${BASELINE_ROOT}/harness"
  "--property=StandardOutput=append:${runner_log}"
  "--property=StandardError=append:${runner_log}"
  /usr/bin/python3
  "${BASELINE_ROOT}/harness/sysbench_runner.py"
  --topology baseline
  --sysbench-binary /mnt/nvme/src/sysbench-v1.0.20/src/sysbench
  --harness-dir "${BASELINE_ROOT}/harness"
  --evidence-root "${BASELINE_ROOT}/evidence/populated-matrix"
  --mysql-host 127.0.0.1
  --mysql-port 6000
  --mysql-db sbtest_baseline
  --routing off
  --pd-config-url http://127.0.0.1:2379/pd/api/v1/config
  --workload "${workload}"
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
  state=$(ssh "${CONTROL_HOST}" "systemctl show ${unit}.service --value --property=ActiveState")
  case "${state}" in
    active | activating | deactivating) sleep 10 ;;
    *) break ;;
  esac
done

result=$(ssh "${CONTROL_HOST}" "systemctl show ${unit}.service --value --property=Result")
if [[ "${result}" != success ]]; then
  ssh "${CONTROL_HOST}" "tail -80 ${runner_log}" >&2
  echo "baseline scenario failed: unit=${unit} result=${result}" >&2
  exit 1
fi

ssh "${CONTROL_HOST}" "tail -20 ${runner_log}"
echo "baseline scenario passed: unit=${unit} log=${runner_log}"
