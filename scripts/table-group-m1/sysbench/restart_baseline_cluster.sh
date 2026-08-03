#!/usr/bin/env bash
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

set -euo pipefail

readonly CONTROL_HOST="${CONTROL_HOST:-i4i-test-4}"
readonly BASELINE_ROOT="${BASELINE_ROOT:-/mnt/nvme/table-group-m1-compare/baseline}"
readonly PD_UNIT="tg-m1-sb-baseline-pd"
readonly TIKV_UNIT="tg-m1-sb-baseline-tikv"
readonly TIDB_UNIT="tg-m1-sb-baseline-tidb"
readonly TIPROXY_UNIT="tg-m1-sb-baseline-tiproxy"
readonly CANDIDATE_PD_UNIT="tg-m1-sysbench-clean1-pd"
readonly CANDIDATE_BULK_PD_UNIT="tg-m1-sb-bulk-pd"
readonly CANDIDATE_CSE_UNIT="tg-m1-sysbench-clean1-cse"
readonly CANDIDATE_BOOTSTRAP_CSE_UNIT="tg-m1-sb-bulk-bootstrap-cse"
readonly CANDIDATE_TIPROXY_UNIT="tg-m1-sysbench-clean1-tiproxy"
readonly PD_URL="http://127.0.0.1:2379"

readonly -a STORAGE_HOSTS=(i4i-test-1 i4i-test-2 i4i-test-3)
readonly -a STORAGE_IPS=(172.31.37.44 172.31.40.73 172.31.35.208)

stop_remote_unit() {
  local host=$1
  local unit=$2
  ssh "${host}" "sudo systemctl stop ${unit}.service 2>/dev/null || true; sudo systemctl reset-failed ${unit}.service 2>/dev/null || true"
}

stop_storage_host() {
  local host=$1
  ssh "${host}" \
    "sudo systemctl stop \
       ${TIDB_UNIT}.service \
       ${TIKV_UNIT}.service \
       ${CANDIDATE_CSE_UNIT}.service \
       ${CANDIDATE_BOOTSTRAP_CSE_UNIT}.service 2>/dev/null || true; \
     sudo systemctl reset-failed \
       ${TIDB_UNIT}.service \
       ${TIKV_UNIT}.service \
       ${CANDIDATE_CSE_UNIT}.service \
       ${CANDIDATE_BOOTSTRAP_CSE_UNIT}.service 2>/dev/null || true"
}

stop_cluster() {
  for unit in "${TIPROXY_UNIT}" "${CANDIDATE_TIPROXY_UNIT}"; do
    stop_remote_unit "${CONTROL_HOST}" "${unit}"
  done
  local host pid
  local -a pids=()
  for host in "${STORAGE_HOSTS[@]}"; do
    stop_storage_host "${host}" &
    pids+=("$!")
  done
  for pid in "${pids[@]}"; do
    wait "${pid}"
  done
  for unit in "${PD_UNIT}" "${CANDIDATE_PD_UNIT}" "${CANDIDATE_BULK_PD_UNIT}"; do
    stop_remote_unit "${CONTROL_HOST}" "${unit}"
  done
}

start_pd() {
  ssh "${CONTROL_HOST}" "sudo systemd-run \
    --unit=${PD_UNIT} \
    --description='TiUP nightly baseline PD for Sysbench' \
    --property=User=ec2-user \
    --property=Group=ec2-user \
    --property=LimitNOFILE=1048576 \
    --property=WorkingDirectory=${BASELINE_ROOT} \
    --property=TimeoutStopSec=30 \
    --property=StandardOutput=append:${BASELINE_ROOT}/log/pd-sysbench.stdout \
    --property=StandardError=append:${BASELINE_ROOT}/log/pd-sysbench.stdout \
    ${BASELINE_ROOT}/bin/pd-server \
    --name=pd-sysbench-baseline \
    --data-dir=${BASELINE_ROOT}/data/pd-v2 \
    --client-urls=http://0.0.0.0:2379 \
    --advertise-client-urls=http://172.31.36.41:2379 \
    --peer-urls=http://0.0.0.0:2380 \
    --advertise-peer-urls=http://172.31.36.41:2380 \
    --initial-cluster=pd-sysbench-baseline=http://172.31.36.41:2380 \
    --config=${BASELINE_ROOT}/conf/pd.toml"
  for attempt in $(seq 1 60); do
    if ssh "${CONTROL_HOST}" "curl -fsS ${PD_URL}/pd/api/v1/health >/dev/null"; then
      return 0
    fi
    sleep 1
  done
  echo "baseline PD did not become healthy" >&2
  return 1
}

start_tikv() {
  local host=$1
  local ip=$2
  ssh "${host}" "sudo systemd-run \
    --unit=${TIKV_UNIT} \
    --description='TiUP nightly baseline TiKV for Sysbench' \
    --property=User=ec2-user \
    --property=Group=ec2-user \
    --property=LimitNOFILE=1048576 \
    --property=WorkingDirectory=${BASELINE_ROOT} \
    --property=TimeoutStopSec=30 \
    --property=StandardOutput=append:${BASELINE_ROOT}/log/tikv-sysbench.stdout \
    --property=StandardError=append:${BASELINE_ROOT}/log/tikv-sysbench.stdout \
    ${BASELINE_ROOT}/bin/tikv-server \
    --config=${BASELINE_ROOT}/conf/tikv.toml \
    --data-dir=${BASELINE_ROOT}/data/tikv \
    --addr=${ip}:20160 \
    --advertise-addr=${ip}:20160 \
    --status-addr=${ip}:20180 \
    --pd-endpoints=172.31.36.41:2379 \
    --log-file=${BASELINE_ROOT}/log/tikv-sysbench.log"
}

wait_for_stores() {
  for attempt in $(seq 1 120); do
    local up
    up=$(ssh "${CONTROL_HOST}" "curl -fsS ${PD_URL}/pd/api/v1/stores | jq '[.stores[] | select(.store.state_name==\"Up\")] | length'" || true)
    if [[ "${up}" == 3 ]]; then
      return 0
    fi
    sleep 1
  done
  echo "baseline TiKV stores did not become healthy" >&2
  return 1
}

start_tidb() {
  local host=$1
  local ip=$2
  ssh "${host}" "sudo systemd-run \
    --unit=${TIDB_UNIT} \
    --description='TiUP nightly baseline TiDB for Sysbench' \
    --property=User=ec2-user \
    --property=Group=ec2-user \
    --property=LimitNOFILE=1048576 \
    --property=WorkingDirectory=${BASELINE_ROOT} \
    --property=TimeoutStopSec=30 \
    --property=StandardOutput=append:${BASELINE_ROOT}/log/tidb-sysbench.stdout \
    --property=StandardError=append:${BASELINE_ROOT}/log/tidb-sysbench.stdout \
    ${BASELINE_ROOT}/bin/tidb-server \
    -config=${BASELINE_ROOT}/conf/tidb.toml \
    -store=tikv \
    -path=172.31.36.41:2379 \
    -host=0.0.0.0 \
    -P=4000 \
    -status-host=0.0.0.0 \
    -status=2380 \
    -advertise-address=${ip} \
    -log-file=${BASELINE_ROOT}/log/tidb-sysbench.log"
}

wait_for_tidb() {
  local host=$1
  for attempt in $(seq 1 60); do
    if ssh "${host}" \
      "curl -fsS http://127.0.0.1:2380/status >/dev/null && ss -lnt | grep -q ':4000 '"; then
      return 0
    fi
    sleep 1
  done
  echo "baseline TiDB did not become healthy on ${host}" >&2
  return 1
}

start_tiproxy() {
  ssh "${CONTROL_HOST}" "sudo systemd-run \
    --unit=${TIPROXY_UNIT} \
    --description='TiUP nightly baseline TiProxy for Sysbench' \
    --property=User=ec2-user \
    --property=Group=ec2-user \
    --property=LimitNOFILE=1048576 \
    --property=WorkingDirectory=${BASELINE_ROOT} \
    --property=TimeoutStopSec=30 \
    --property=StandardOutput=append:${BASELINE_ROOT}/log/tiproxy-sysbench.stdout \
    --property=StandardError=append:${BASELINE_ROOT}/log/tiproxy-sysbench.stdout \
    ${BASELINE_ROOT}/bin/tiproxy --config=${BASELINE_ROOT}/conf/tiproxy.toml"
  for attempt in $(seq 1 60); do
    if ssh "${CONTROL_HOST}" "curl -fsS http://127.0.0.1:3080/api/debug/health >/dev/null && ss -lnt | grep -q ':6000 '"; then
      return 0
    fi
    sleep 1
  done
  echo "baseline TiProxy did not become healthy" >&2
  return 1
}

freeze_pd_schedulers() {
  ssh "${CONTROL_HOST}" bash -s <<'REMOTE'
set -euo pipefail
for key in leader-schedule-limit region-schedule-limit hot-region-schedule-limit merge-schedule-limit; do
  curl -fsS -X POST -H 'Content-Type: application/json' \
    --data "{\"${key}\":0}" \
    http://127.0.0.1:2379/pd/api/v1/config >/dev/null
done
limits=$(curl -fsS http://127.0.0.1:2379/pd/api/v1/config | jq -c \
  '.schedule | [.["leader-schedule-limit"], .["region-schedule-limit"], .["hot-region-schedule-limit"], .["merge-schedule-limit"]]')
[[ "${limits}" == '[0,0,0,0]' ]]
REMOTE
}

require_final_gates() {
  ssh "${CONTROL_HOST}" bash -s <<'REMOTE'
set -euo pipefail
readonly pd_url=http://127.0.0.1:2379

for attempt in $(seq 1 120); do
  tidb_ready=1
  for endpoint in 172.31.37.44:2380 172.31.40.73:2380 172.31.35.208:2380; do
    curl -fsS "http://${endpoint}/status" >/dev/null || tidb_ready=0
  done
  stores=$(curl -fsS "${pd_url}/pd/api/v1/stores" | jq '[.stores[] | select(.store.state_name == "Up")] | length' || true)
  operators=$(curl -fsS "${pd_url}/pd/api/v1/operators" | jq 'length' || true)
  pending=$(curl -fsS "${pd_url}/pd/api/v1/regions/check/pending-peer" | jq '.count // (.regions | length)' || true)
  missing=$(curl -fsS "${pd_url}/pd/api/v1/regions/check/miss-peer" | jq '.count // (.regions | length)' || true)
  down=$(curl -fsS "${pd_url}/pd/api/v1/regions/check/down-peer" | jq '.count // (.regions | length)' || true)
  limits=$(curl -fsS "${pd_url}/pd/api/v1/config" | jq -c \
    '.schedule | [.["leader-schedule-limit"], .["region-schedule-limit"], .["hot-region-schedule-limit"], .["merge-schedule-limit"]]' || true)
  if [[ "${tidb_ready}" == 1 && "${stores}" == 3 && "${operators}" == 0 && "${pending}" == 0 &&
    "${missing}" == 0 && "${down}" == 0 && "${limits}" == '[0,0,0,0]' ]] &&
    curl -fsS http://127.0.0.1:3080/api/debug/health >/dev/null; then
    echo "baseline final gates passed: nightly 3 TiDB + 3 TiKV through TiProxy"
    exit 0
  fi
  sleep 1
done

echo "baseline final gates did not converge" >&2
exit 1
REMOTE
}

stop_cluster
start_pd
for index in "${!STORAGE_HOSTS[@]}"; do
  start_tikv "${STORAGE_HOSTS[index]}" "${STORAGE_IPS[index]}"
done
wait_for_stores
for index in "${!STORAGE_HOSTS[@]}"; do
  start_tidb "${STORAGE_HOSTS[index]}" "${STORAGE_IPS[index]}"
done
for host in "${STORAGE_HOSTS[@]}"; do
  wait_for_tidb "${host}"
done
start_tiproxy
freeze_pd_schedulers
require_final_gates
