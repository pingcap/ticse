#!/usr/bin/env bash
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

set -euo pipefail

readonly CONTROL_HOST="${CONTROL_HOST:-i4i-test-4}"
readonly CSE_HOST_1="${CSE_HOST_1:-i4i-test-1}"
readonly CSE_HOST_2="${CSE_HOST_2:-i4i-test-2}"
readonly CSE_HOST_3="${CSE_HOST_3:-i4i-test-3}"
readonly CANDIDATE_ROOT="${CANDIDATE_ROOT:-/mnt/nvme/table-group-m1-sysbench/formal-ad0fca3b-clean1}"
readonly LEADER_LAYOUT="${LEADER_LAYOUT:-${CANDIDATE_ROOT}/evidence/leader-layout-canonical-20260802T080000Z/regions.after.json}"
readonly CSE_UNIT="tg-m1-sysbench-clean1-cse"
readonly TIPROXY_UNIT="tg-m1-sysbench-clean1-tiproxy"
readonly PD_URL="http://127.0.0.1:2379"
readonly RECOVERY_LEADER_GUARD="${CANDIDATE_ROOT}/run/recovery-leader-guard"
readonly RECOVERY_STORE_STARTS="${RECOVERY_LEADER_GUARD}.store-starts.json"
readonly TIMESTAMP_LEASE_WINDOWS=256
readonly RECOVERY_LEADER_BINDINGS_CSV="${RECOVERY_LEADER_BINDINGS_CSV:-20:5,24:4,28:1}"

readonly -a CSE_HOSTS=("${CSE_HOST_1}" "${CSE_HOST_2}" "${CSE_HOST_3}")
IFS=',' read -r -a recovery_leader_bindings <<<"${RECOVERY_LEADER_BINDINGS_CSV}"
readonly -a RECOVERY_LEADER_BINDINGS=("${recovery_leader_bindings[@]}")
unset recovery_leader_bindings

if [[ "${#RECOVERY_LEADER_BINDINGS[@]}" != 3 ]]; then
  echo "recovery leader bindings must contain exactly three region:store pairs" >&2
  exit 2
fi

stop_components() {
  ssh "${CONTROL_HOST}" "sudo systemctl stop ${TIPROXY_UNIT}.service 2>/dev/null || true"
  local host
  local -a pids=()
  for host in "${CSE_HOSTS[@]}"; do
    ssh "${host}" \
      "sudo systemctl stop ${CSE_UNIT}.service 2>/dev/null || true; \
       sudo systemctl reset-failed ${CSE_UNIT}.service 2>/dev/null || true" &
    pids+=("$!")
  done
  local pid
  for pid in "${pids[@]}"; do
    wait "${pid}"
  done
}

start_cse() {
  local host=$1
  ssh "${host}" \
    "sudo systemd-run \
      --unit=${CSE_UNIT} \
      --description='formal Sysbench clean1 CSE restart' \
      --property=User=ec2-user \
      --property=Group=ec2-user \
      --property=WorkingDirectory=${CANDIDATE_ROOT} \
      --property=LimitNOFILE=1048576 \
      --property=StandardOutput=append:${CANDIDATE_ROOT}/logs/cse.stdout \
      --property=StandardError=append:${CANDIDATE_ROOT}/logs/cse.stdout \
      --setenv=TG_M1_PROTOTYPE_LOCAL_LOCK_OWNERSHIP=1 \
      --setenv=RUST_BACKTRACE=1 \
      --setenv=MALLOC_CONF=prof:true,prof_active:false \
      ${CANDIDATE_ROOT}/bin/tikv-server \
      --config=${CANDIDATE_ROOT}/config/cse.toml"
}

start_all_cse() {
  local host
  local status=0
  local -a pids=()
  for host in "${CSE_HOSTS[@]}"; do
    start_cse "${host}" &
    pids+=("$!")
  done
  local pid
  for pid in "${pids[@]}"; do
    if ! wait "${pid}"; then
      status=1
    fi
  done
  return "${status}"
}

restore_leader_layout() {
  ssh "${CONTROL_HOST}" bash -s -- \
    "${LEADER_LAYOUT}" "${PD_URL}" <<'REMOTE'
set -euo pipefail

readonly layout=$1
readonly pd_url=$2

transfer_leader() {
  local region_id=$1
  local target_store=$2
  local body
  local code
  local current_store
  local poll
  body=$(jq -nc \
    --argjson region_id "${region_id}" \
    --argjson target_store "${target_store}" \
    '{name:"transfer-leader",region_id:$region_id,to_store_id:$target_store}')

  local attempt
  for attempt in $(seq 1 60); do
    current_store=$(curl -fsS "${pd_url}/pd/api/v1/region/id/${region_id}" | jq -r .leader.store_id)
    if [[ "${current_store}" == "${target_store}" ]]; then
      return 0
    fi

    code=$(curl -sS -o /tmp/table-group-m1-transfer-leader.out -w '%{http_code}' \
      -X POST "${pd_url}/pd/api/v1/operators" \
      -H 'Content-Type: application/json' \
      -d "${body}" || true)
    if [[ "${code}" == 200 ]]; then
      for poll in $(seq 1 20); do
        current_store=$(curl -fsS "${pd_url}/pd/api/v1/region/id/${region_id}" | jq -r .leader.store_id)
        if [[ "${current_store}" == "${target_store}" ]]; then
          return 0
        fi
        sleep 0.25
      done
    fi
    sleep 1
  done

  printf 'failed to transfer Region %s leader to Store %s; current Store is %s: ' \
    "${region_id}" "${target_store}" "${current_store}" >&2
  cat /tmp/table-group-m1-transfer-leader.out >&2
  return 1
}

while IFS=$'\t' read -r region_id target_store; do
  current_store=$(curl -fsS "${pd_url}/pd/api/v1/region/id/${region_id}" | jq -r .leader.store_id)
  if [[ "${current_store}" != "${target_store}" ]]; then
    transfer_leader "${region_id}" "${target_store}"
  fi
done < <(jq -r '.regions[] | [.id, .leader.store_id] | @tsv' "${layout}")
REMOTE
}

capture_store_start_timestamps() {
  ssh "${CONTROL_HOST}" bash -s -- \
    "${PD_URL}" "${RECOVERY_STORE_STARTS}" \
    "${RECOVERY_LEADER_BINDINGS[@]}" <<'REMOTE'
set -euo pipefail

readonly pd_url=$1
readonly output=$2
shift 2
readonly -a recovery_leader_bindings=("$@")
readonly temporary="${output}.tmp.$$"

mkdir -p "$(dirname "${output}")"
{
  for binding in "${recovery_leader_bindings[@]}"; do
    store_id=${binding##*:}
    start_timestamp=$(curl -fsS "${pd_url}/pd/api/v1/store/${store_id}" | \
      jq -er '.store.start_timestamp')
    printf '%s\t%s\n' "${store_id}" "${start_timestamp}"
  done
} | jq -Rn \
  '[inputs | split("\t") | {(.[0]): (.[1] | tonumber)}] | add' > "${temporary}"
mv "${temporary}" "${output}"
REMOTE
}

pin_recovery_leaders_during_recovery() {
  ssh "${CONTROL_HOST}" bash -s -- \
    "${RECOVERY_LEADER_GUARD}" "${PD_URL}" "${RECOVERY_STORE_STARTS}" \
    "${RECOVERY_LEADER_BINDINGS[@]}" <<'REMOTE'
set -euo pipefail

readonly guard=$1
readonly ready="${guard}.ready"
readonly pd_url=$2
readonly store_starts=$3
shift 3
readonly -a RECOVERY_LEADER_BINDINGS=("$@")

for attempt in $(seq 1 720); do
  if [[ ! -e "${guard}" ]]; then
    if [[ -e "${ready}" ]]; then
      exit 0
    fi
    echo 'recovery leader guard stopped before recovery was acknowledged' >&2
    exit 1
  fi

  all_ready=1
  for binding in "${RECOVERY_LEADER_BINDINGS[@]}"; do
    region_id=${binding%%:*}
    store_id=${binding##*:}
    old_start=$(jq -r --arg store_id "${store_id}" \
      '.[$store_id] // empty' "${store_starts}")

    if ! store=$(curl -fsS "${pd_url}/pd/api/v1/store/${store_id}" 2>/dev/null); then
      all_ready=0
      continue
    fi
    state=$(jq -r .store.state_name <<<"${store}")
    start_timestamp=$(jq -r .store.start_timestamp <<<"${store}")
    if [[ "${state}" != Up || -z "${old_start}" || \
        "${start_timestamp}" == "${old_start}" ]]; then
      all_ready=0
      continue
    fi

    if ! region=$(curl -fsS "${pd_url}/pd/api/v1/region/id/${region_id}" 2>/dev/null); then
      all_ready=0
      continue
    fi
    leader=$(jq -r '.leader.store_id // 0' <<<"${region}")
    if [[ "${leader}" != "${store_id}" ]]; then
      all_ready=0
      body=$(jq -nc \
        --argjson region_id "${region_id}" \
        --argjson store_id "${store_id}" \
        '{name:"transfer-leader",region_id:$region_id,to_store_id:$store_id}')
      curl -sS -o "/tmp/table-group-m1-recovery-leader-${region_id}.out" \
        -X POST "${pd_url}/pd/api/v1/operators" \
        -H 'Content-Type: application/json' \
        -d "${body}" >/dev/null || true
    fi
  done

  if [[ "${all_ready}" == 1 ]]; then
    touch "${ready}"
  fi
  sleep 0.25
done

echo 'recovery leader guard exceeded the CSE recovery window' >&2
exit 1
REMOTE
}

wait_for_recovery_leader_guard_ready() {
  ssh "${CONTROL_HOST}" bash -s -- "${RECOVERY_LEADER_GUARD}.ready" <<'REMOTE'
set -euo pipefail
readonly ready=$1
for attempt in $(seq 1 360); do
  if [[ -e "${ready}" ]]; then
    exit 0
  fi
  sleep 0.25
done
echo 'recovery leader guard did not acknowledge recovery within 90 seconds' >&2
exit 1
REMOTE
}

start_and_wait_for_all_cse_with_recovery_guard() {
  local cse_status=1
  local guard_ready_status=1
  local guard_status
  local guard_pid
  local start_status=1

  ssh "${CONTROL_HOST}" \
    "mkdir -p $(dirname "${RECOVERY_LEADER_GUARD}") && \
     rm -f ${RECOVERY_LEADER_GUARD}.ready && \
     touch ${RECOVERY_LEADER_GUARD}"
  pin_recovery_leaders_during_recovery &
  guard_pid=$!

  # Each embedded SQL recovery Region needs Raft quorum from all three stores.
  # Start every CSE concurrently while the guard restores the cyclic canonical
  # leaders, then keep the guard alive until every SQL listener is ready.
  if start_all_cse; then
    start_status=0
  fi
  if [[ "${start_status}" == 0 ]] && wait_for_recovery_leader_guard_ready; then
    guard_ready_status=0
    if wait_for_all_cse; then
      cse_status=0
    else
      cse_status=$?
    fi
  fi
  ssh "${CONTROL_HOST}" "rm -f ${RECOVERY_LEADER_GUARD}" || true
  if wait "${guard_pid}"; then
    guard_status=0
  else
    guard_status=$?
  fi
  ssh "${CONTROL_HOST}" \
    "rm -f ${RECOVERY_LEADER_GUARD}.ready ${RECOVERY_STORE_STARTS}" || true

  if [[ "${start_status}" != 0 ]]; then
    return "${start_status}"
  fi
  if [[ "${cse_status}" != 0 ]]; then
    return "${cse_status}"
  fi
  if [[ "${guard_ready_status}" != 0 ]]; then
    return "${guard_ready_status}"
  fi
  return "${guard_status}"
}

wait_for_cse() {
  local host=$1
  ssh "${host}" bash -s -- "${CSE_UNIT}" <<'REMOTE'
set -euo pipefail
readonly unit=$1
for attempt in $(seq 1 90); do
  state=$(systemctl is-active "${unit}.service" || true)
  if [[ "${state}" == failed ]]; then
    journalctl -u "${unit}.service" -n 160 --no-pager >&2
    exit 1
  fi
  if curl -fsS http://127.0.0.1:20180/status >/dev/null && \
      ss -lnt | grep -q ':4000 '; then
    exit 0
  fi
  sleep 1
done
echo "${unit} did not become ready" >&2
exit 1
REMOTE
}

wait_for_all_cse() {
  local host
  local -a pids=()
  for host in "${CSE_HOSTS[@]}"; do
    wait_for_cse "${host}" &
    pids+=("$!")
  done
  local pid
  for pid in "${pids[@]}"; do
    wait "${pid}"
  done
}

start_tiproxy() {
  ssh "${CONTROL_HOST}" \
    "sudo systemd-run \
      --unit=${TIPROXY_UNIT} \
      --description='formal Sysbench clean1 TiProxy' \
      --property=User=ec2-user \
      --property=Group=ec2-user \
      --property=WorkingDirectory=${CANDIDATE_ROOT} \
      --property=LimitNOFILE=1048576 \
      ${CANDIDATE_ROOT}/bin/tiproxy \
      --config=${CANDIDATE_ROOT}/config/tiproxy.toml"
}

freeze_tiproxy_migrations() {
  ssh "${CONTROL_HOST}" bash -s <<'REMOTE'
set -euo pipefail

readonly api=http://127.0.0.1:3080/api/admin/config/
for attempt in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:3080/api/debug/health >/dev/null; then
    break
  fi
  sleep 1
done

# Keep ordinary TiProxy balancing from racing the first Table Group route
# statement. The first statement still selects the exact PD Table Group leader.
for setting in \
  'balance.policy = "connection"' \
  'balance.routing-policy = "random"' \
  'balance.conn-count.count-ratio-threshold = 1000'; do
  printf '%s\n' "${setting}" | curl -fsS -X PUT --data-binary @- "${api}" >/dev/null
done

config=$(curl -fsS "${api}?format=json")
[[ "$(jq -r '.balance.policy' <<<"${config}")" == connection ]]
[[ "$(jq -r '.balance["routing-policy"]' <<<"${config}")" == random ]]
[[ "$(jq -r '.balance["conn-count"]["count-ratio-threshold"]' <<<"${config}")" == 1000 ]]
REMOTE
}

require_final_gates() {
  ssh "${CONTROL_HOST}" bash -s -- \
    "${PD_URL}" "${LEADER_LAYOUT}" "${TIMESTAMP_LEASE_WINDOWS}" <<'REMOTE'
set -euo pipefail
readonly pd_url=$1
readonly leader_layout=$2
readonly timestamp_lease_windows=$3

for endpoint in \
  172.31.37.44:20180 \
  172.31.40.73:20180 \
  172.31.35.208:20180; do
  metrics=$(curl -fsS "http://${endpoint}/metrics")
  grep -q "tikv_local_transaction_lease_events_total{event=\"prefetch\",kind=\"timestamp\"} ${timestamp_lease_windows}" <<<"${metrics}"
  grep -q 'tikv_local_transaction_lease_events_total{event="install",kind="timestamp"} 1' <<<"${metrics}"
  grep -q 'tikv_local_transaction_lease_events_total{event="refill",kind="timestamp"} 0' <<<"${metrics}"
  ! grep -Eq '^tikv_local_transaction_path_total\{path="lease_exhausted"\} [1-9][0-9]*$' <<<"${metrics}"
done

counts=$(curl -fsS "${pd_url}/pd/api/v1/stores" | \
  jq -c '[.stores[] | {key:(.store.id|tostring),value:.status.leader_count}] | sort_by(.key|tonumber) | from_entries')
expected_counts=$(jq -c '
  [.regions[].leader.store_id] |
  group_by(.) |
  map({key:(.[0] | tostring),value:length}) |
  from_entries
' "${leader_layout}")
[[ "${counts}" == "${expected_counts}" ]]

# Require the complete canonical mapping to remain stable after startup. Matching
# aggregate counts alone can place active Sysbench fragments on the wrong store.
sleep 5
while IFS=$'\t' read -r region_id target_store; do
  leader=$(curl -fsS "${pd_url}/pd/api/v1/region/id/${region_id}" | jq -r .leader.store_id)
  [[ "${leader}" == "${target_store}" ]]
done < <(jq -r '.regions[] | [.id, .leader.store_id] | @tsv' "${leader_layout}")

limits=$(curl -fsS "${pd_url}/pd/api/v1/config" | jq -c \
  '.schedule | [.["leader-schedule-limit"], .["region-schedule-limit"], .["hot-region-schedule-limit"], .["merge-schedule-limit"]]')
[[ "${limits}" == '[0,0,0,0]' ]]
[[ "$(curl -fsS "${pd_url}/pd/api/v1/operators")" == '[]' ]]
for check in pending-peer miss-peer down-peer; do
  count=$(curl -fsS "${pd_url}/pd/api/v1/regions/check/${check}" | jq -r .count)
  [[ "${count}" == 0 ]]
done

for attempt in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:3080/api/debug/health >/dev/null; then
    printf 'candidate restart gates passed: leaders=%s schedulers=%s\n' "${counts}" "${limits}"
    exit 0
  fi
  sleep 1
done
exit 1
REMOTE
}

capture_store_start_timestamps
stop_components
start_and_wait_for_all_cse_with_recovery_guard
restore_leader_layout
start_tiproxy
freeze_tiproxy_migrations
require_final_gates
