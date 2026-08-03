#!/usr/bin/env bash
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

set -euo pipefail

readonly CONTROL_HOST="${CONTROL_HOST:-i4i-test-4}"
readonly CANDIDATE_ROOT="${CANDIDATE_ROOT:-/mnt/nvme/table-group-m1-sysbench/formal-ad0fca3b-clean1}"
readonly RESTART_SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/restart_candidate_cluster.sh"
readonly CANDIDATE_PD_UNIT="tg-m1-sysbench-clean1-pd"
readonly BASELINE_PD_UNIT="tg-m1-sb-baseline-pd"
readonly BASELINE_TIPROXY_UNIT="tg-m1-sb-baseline-tiproxy"
readonly BASELINE_TIKV_UNIT="tg-m1-sb-baseline-tikv"
readonly BASELINE_TIDB_UNIT="tg-m1-sb-baseline-tidb"
readonly -a STORAGE_HOSTS=(i4i-test-1 i4i-test-2 i4i-test-3)

stop_baseline() {
  ssh "${CONTROL_HOST}" \
    "sudo systemctl stop ${BASELINE_TIPROXY_UNIT}.service ${BASELINE_PD_UNIT}.service 2>/dev/null || true"

  local host
  local -a pids=()
  for host in "${STORAGE_HOSTS[@]}"; do
    ssh "${host}" \
      "sudo systemctl stop ${BASELINE_TIDB_UNIT}.service ${BASELINE_TIKV_UNIT}.service 2>/dev/null || true" &
    pids+=("$!")
  done
  local pid
  for pid in "${pids[@]}"; do
    wait "${pid}"
  done
}

start_candidate_pd() {
  ssh "${CONTROL_HOST}" \
    "sudo systemctl stop ${CANDIDATE_PD_UNIT}.service 2>/dev/null || true; \
     sudo systemctl reset-failed ${CANDIDATE_PD_UNIT}.service 2>/dev/null || true; \
     sudo systemd-run \
       --unit=${CANDIDATE_PD_UNIT} \
       --description='formal Sysbench clean1 PD restore' \
       --property=User=ec2-user \
       --property=Group=ec2-user \
       --property=LimitNOFILE=1048576 \
       --property=WorkingDirectory=${CANDIDATE_ROOT} \
       --property=StandardOutput=append:${CANDIDATE_ROOT}/logs/pd.stdout \
       --property=StandardError=append:${CANDIDATE_ROOT}/logs/pd.stdout \
       ${CANDIDATE_ROOT}/bin/pd-server \
       --name=pd-clean1 \
       --data-dir=${CANDIDATE_ROOT}/runtime/pd-data \
       --client-urls=http://0.0.0.0:2379 \
       --advertise-client-urls=http://172.31.36.41:2379 \
       --peer-urls=http://0.0.0.0:2380 \
       --advertise-peer-urls=http://172.31.36.41:2380 \
       --initial-cluster=pd-clean1=http://172.31.36.41:2380 \
       --config=${CANDIDATE_ROOT}/config/pd.toml"

  for _ in $(seq 1 90); do
    if ssh "${CONTROL_HOST}" \
      "curl -fsS http://127.0.0.1:2379/pd/api/v1/health >/dev/null"; then
      return 0
    fi
    sleep 1
  done
  echo "candidate PD did not become healthy" >&2
  return 1
}

stop_baseline
start_candidate_pd
env CANDIDATE_ROOT="${CANDIDATE_ROOT}" bash "${RESTART_SCRIPT}"
