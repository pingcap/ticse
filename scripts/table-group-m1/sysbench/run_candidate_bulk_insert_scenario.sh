#!/usr/bin/env bash
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

set -euo pipefail

readonly CONTROL_HOST="${CONTROL_HOST:-i4i-test-4}"
readonly SOURCE_ROOT="${SOURCE_ROOT:-/mnt/nvme/table-group-m1-sysbench/formal-ad0fca3b-clean1}"
readonly SYSBENCH_BINARY="${SYSBENCH_BINARY:-/mnt/nvme/src/sysbench-v1.0.20/src/sysbench}"
readonly SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly RESTART_SCRIPT="${SCRIPT_DIR}/restart_candidate_cluster.sh"
readonly MATERIALIZE_CSE_ROOT_SCRIPT="${SCRIPT_DIR}/materialize_candidate_bulk_cse_root.sh"
readonly SOURCE_LEADER_LAYOUT="${SOURCE_ROOT}/evidence/leader-layout-canonical-20260802T080000Z/regions.after.json"
readonly PD_UNIT="tg-m1-sb-bulk-pd"
readonly BOOTSTRAP_CSE_UNIT="tg-m1-sb-bulk-bootstrap-cse"
readonly ACTIVE_CSE_UNIT="tg-m1-sysbench-clean1-cse"
readonly ACTIVE_TIPROXY_UNIT="tg-m1-sysbench-clean1-tiproxy"
readonly -a CSE_HOSTS=(i4i-test-1 i4i-test-2 i4i-test-3)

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
readonly BULK_ROOT="${BULK_ROOT:-/mnt/nvme/table-group-m1-sysbench/bulk-t${threads}-${stamp}}"
readonly PD_NAME="pd-bulk-t${threads}"
readonly control_dir="${BULK_ROOT}/evidence/control-bulk-insert-t${threads}-${stamp}"
readonly runner_log="${control_dir}/runner.log"
readonly runner_unit="tg-m1-sb-candidate-bulk-insert-t${threads}-${stamp}"
readonly runtime_leader_layout="${BULK_ROOT}/evidence/bootstrap/leader-layout.runtime.json"
runtime_recovery_leader_bindings=""

stop_existing_topologies() {
  ssh "${CONTROL_HOST}" \
    "sudo systemctl stop \
       tg-m1-sb-baseline-tiproxy.service \
       tg-m1-sb-baseline-pd.service \
       ${ACTIVE_TIPROXY_UNIT}.service \
       tg-m1-sysbench-clean1-pd.service \
       ${PD_UNIT}.service 2>/dev/null || true"

  local host
  local -a pids=()
  for host in "${CSE_HOSTS[@]}"; do
    ssh "${host}" \
      "sudo systemctl stop \
         tg-m1-sb-baseline-tidb.service \
         tg-m1-sb-baseline-tikv.service \
         ${ACTIVE_CSE_UNIT}.service \
         ${BOOTSTRAP_CSE_UNIT}.service 2>/dev/null || true; \
       sudo systemctl reset-failed \
         ${ACTIVE_CSE_UNIT}.service \
         ${BOOTSTRAP_CSE_UNIT}.service 2>/dev/null || true" &
    pids+=("$!")
  done
  local pid
  for pid in "${pids[@]}"; do
    wait "${pid}"
  done
}

materialize_control_root() {
  ssh "${CONTROL_HOST}" env \
    SOURCE_ROOT="${SOURCE_ROOT}" BULK_ROOT="${BULK_ROOT}" bash -s <<'REMOTE'
set -euo pipefail

mkdir -p "${BULK_ROOT}"/{bin,config,evidence,harness,logs,run,runtime}
ln -sfn "${SOURCE_ROOT}/bin/pd-server" "${BULK_ROOT}/bin/pd-server"
ln -sfn "${SOURCE_ROOT}/bin/cse-ctl" "${BULK_ROOT}/bin/cse-ctl"
ln -sfn "${SOURCE_ROOT}/bin/tiproxy" "${BULK_ROOT}/bin/tiproxy"
cp -a "${SOURCE_ROOT}/harness/." "${BULK_ROOT}/harness/"
sed "s#${SOURCE_ROOT}#${BULK_ROOT}#g" \
  "${SOURCE_ROOT}/config/pd.toml" > "${BULK_ROOT}/config/pd.toml"
sed "s#${SOURCE_ROOT}#${BULK_ROOT}#g" \
  "${SOURCE_ROOT}/config/tiproxy.toml" > "${BULK_ROOT}/config/tiproxy.toml"
REMOTE
}

materialize_cse_root() {
  local host=$1
  ssh "${host}" env \
    SOURCE_ROOT="${SOURCE_ROOT}" BULK_ROOT="${BULK_ROOT}" bash -s < \
    "${MATERIALIZE_CSE_ROOT_SCRIPT}"
}

materialize_fresh_root() {
  materialize_control_root
  local host
  local -a pids=()
  for host in "${CSE_HOSTS[@]}"; do
    materialize_cse_root "${host}" &
    pids+=("$!")
  done
  local pid
  for pid in "${pids[@]}"; do
    wait "${pid}"
  done
}

start_pd() {
  ssh "${CONTROL_HOST}" \
    "sudo systemctl reset-failed ${PD_UNIT}.service 2>/dev/null || true; \
     sudo systemd-run \
       --unit=${PD_UNIT} \
       --description='fresh candidate bulk_insert PD' \
       --property=User=ec2-user \
       --property=Group=ec2-user \
       --property=LimitNOFILE=1048576 \
       --property=WorkingDirectory=${BULK_ROOT} \
       --property=StandardOutput=append:${BULK_ROOT}/logs/pd.stdout \
       --property=StandardError=append:${BULK_ROOT}/logs/pd.stdout \
       ${BULK_ROOT}/bin/pd-server \
       --name=${PD_NAME} \
       --data-dir=${BULK_ROOT}/runtime/pd-data \
       --client-urls=http://0.0.0.0:2379 \
       --advertise-client-urls=http://172.31.36.41:2379 \
       --peer-urls=http://0.0.0.0:2380 \
       --advertise-peer-urls=http://172.31.36.41:2380 \
       --initial-cluster=${PD_NAME}=http://172.31.36.41:2380 \
       --config=${BULK_ROOT}/config/pd.toml"

  for _ in $(seq 1 90); do
    if ssh "${CONTROL_HOST}" \
      "curl -fsS http://127.0.0.1:2379/pd/api/v1/health >/dev/null"; then
      return 0
    fi
    sleep 1
  done
  echo "fresh candidate PD did not become healthy" >&2
  return 1
}

start_bootstrap_cse() {
  local host=$1
  ssh "${host}" \
    "sudo systemd-run \
       --unit=${BOOTSTRAP_CSE_UNIT} \
       --description='fresh candidate bulk_insert bootstrap CSE' \
       --property=User=ec2-user \
       --property=Group=ec2-user \
       --property=LimitNOFILE=1048576 \
       --property=WorkingDirectory=${BULK_ROOT} \
       --property=StandardOutput=append:${BULK_ROOT}/logs/cse.bootstrap.stdout \
       --property=StandardError=append:${BULK_ROOT}/logs/cse.bootstrap.stdout \
       --setenv=RUST_BACKTRACE=1 \
       ${BULK_ROOT}/bin/tikv-server \
      --config=${BULK_ROOT}/config/cse.bootstrap.toml"
}

start_all_bootstrap_cse() {
  local host
  local up
  local -a pids=()
  for host in "${CSE_HOSTS[@]}"; do
    start_bootstrap_cse "${host}" &
    pids+=("$!")
  done
  local pid
  for pid in "${pids[@]}"; do
    wait "${pid}"
  done

  for _ in $(seq 1 120); do
    up=$(ssh "${CONTROL_HOST}" \
      "curl -fsS http://127.0.0.1:2379/pd/api/v1/stores | jq '[.stores[] | select(.store.state_name == \"Up\")] | length'" || true)
    if [[ "${up}" == 3 ]]; then
      return 0
    fi
    sleep 1
  done
  echo "fresh candidate bootstrap stores did not become healthy" >&2
  return 1
}

capture_runtime_store_mapping() {
  ssh "${CONTROL_HOST}" env \
    BULK_ROOT="${BULK_ROOT}" \
    SOURCE_LEADER_LAYOUT="${SOURCE_LEADER_LAYOUT}" bash -s <<'REMOTE'
set -euo pipefail

readonly evidence="${BULK_ROOT}/evidence/bootstrap"
readonly pd_stores="${evidence}/store-mapping.pd-stores.json"
readonly runtime_layout="${evidence}/leader-layout.runtime.json"
readonly canonical_by_address='{"172.31.35.208:20160":"1","172.31.40.73:20160":"4","172.31.37.44:20160":"5"}'
mkdir -p "${evidence}"
curl -fsS http://127.0.0.1:2379/pd/api/v1/stores > "${pd_stores}"
runtime_by_address=$(jq -c '
  [.stores[] |
    select(.store.state_name == "Up") |
    {key:.store.address,value:.store.id}] |
  from_entries
' "${pd_stores}")
actual_ids=$(jq -c '[to_entries[].value] | sort' <<<"${runtime_by_address}")
actual_addresses=$(jq -c '[keys[]] | sort' <<<"${runtime_by_address}")
expected_addresses=$(jq -c '[keys[]] | sort' <<<"${canonical_by_address}")
if [[ "${actual_ids}" != '[1,4,5]' || \
    "${actual_addresses}" != "${expected_addresses}" ]]; then
  printf 'fresh candidate stores are not translatable: ids=%s addresses=%s expected_addresses=%s\n' \
    "${actual_ids}" "${actual_addresses}" "${expected_addresses}" >&2
  exit 1
fi
canonical_to_runtime=$(jq -cn \
  --argjson canonical_by_address "${canonical_by_address}" \
  --argjson runtime_by_address "${runtime_by_address}" '
    reduce ($canonical_by_address | to_entries[]) as $entry (
      {};
      .[$entry.value] = $runtime_by_address[$entry.key]
    )
  ')
jq --argjson store_ids "${canonical_to_runtime}" '
  .regions |= map(
    .leader.store_id = $store_ids[(.leader.store_id | tostring)] |
    {id,leader}
  )
' "${SOURCE_LEADER_LAYOUT}" > "${runtime_layout}"
jq -n \
  --argjson canonical_by_address "${canonical_by_address}" \
  --argjson runtime_by_address "${runtime_by_address}" \
  --argjson canonical_to_runtime "${canonical_to_runtime}" \
  '{
    schema_version:"1.0",
    canonical_store_id_by_address:$canonical_by_address,
    runtime_store_id_by_address:$runtime_by_address,
    canonical_to_runtime_store_id:$canonical_to_runtime,
    result:"passed"
  }' > "${evidence}/store-mapping.json"
jq -nr --argjson stores "${runtime_by_address}" '
  [
    (["20", ($stores["172.31.37.44:20160"] | tostring)] | join(":")),
    (["24", ($stores["172.31.40.73:20160"] | tostring)] | join(":")),
    (["28", ($stores["172.31.35.208:20160"] | tostring)] | join(":"))
  ] |
  join(",")
'
REMOTE
}

create_keyspace_and_table_group() {
  ssh "${CONTROL_HOST}" env \
    BULK_ROOT="${BULK_ROOT}" PD_NAME="${PD_NAME}" bash -s <<'REMOTE'
set -euo pipefail

readonly evidence="${BULK_ROOT}/evidence/bootstrap"
readonly pd_url=http://127.0.0.1:2379
mkdir -p "${evidence}"
jq -nc \
  --arg name "${PD_NAME}" \
  '{id:1,name:$name,config:{region_bound_type:"txn"}}' \
  > "${evidence}/keyspace-create.request.json"
curl -fsS -X POST -H 'Content-Type: application/json' \
  --data-binary @"${evidence}/keyspace-create.request.json" \
  "${pd_url}/pd/api/v2/keyspaces/id" \
  > "${evidence}/keyspace-create.response.json"

token=$(openssl rand -hex 32)
printf '%s\n' "${token}" > "${evidence}/table-group-create.token"
LOG_FILE="${evidence}/table-group-create.log" \
  "${BULK_ROOT}/bin/cse-ctl" table-group create \
  --pd "${pd_url}" \
  --keyspace-id 1 \
  --requested-table-group-id 600000001 \
  --partitions 32 \
  --replicas 3 \
  --operation-token-hex "${token}" \
  > "${evidence}/table-group-create.json" \
  2> "${evidence}/table-group-create.stderr"

[[ "$(jq -r '.identity.keyspace_id' "${evidence}/table-group-create.json")" == 1 ]]
[[ "$(jq -r '.identity.table_group_id' "${evidence}/table-group-create.json")" == 600000001 ]]
[[ "$(jq '[.fragments[]] | length' "${evidence}/table-group-create.json")" == 32 ]]
[[ "$(jq -r '.fragments[] | select(.fragment_id == 0) | .region_id' \
  "${evidence}/table-group-create.json")" == 20 ]]
REMOTE
}

freeze_pd_schedulers() {
  ssh "${CONTROL_HOST}" env BULK_ROOT="${BULK_ROOT}" bash -s <<'REMOTE'
set -euo pipefail

readonly pd_url=http://127.0.0.1:2379
readonly evidence="${BULK_ROOT}/evidence/bootstrap"
for key in \
  leader-schedule-limit \
  region-schedule-limit \
  hot-region-schedule-limit \
  merge-schedule-limit; do
  curl -fsS -X POST -H 'Content-Type: application/json' \
    --data "{\"${key}\":0}" \
    "${pd_url}/pd/api/v1/config" >/dev/null
done
curl -fsS "${pd_url}/pd/api/v1/config" > "${evidence}/pd-config.frozen.json"
limits=$(jq -c \
  '.schedule | [.["leader-schedule-limit"], .["region-schedule-limit"], .["hot-region-schedule-limit"], .["merge-schedule-limit"]]' \
  "${evidence}/pd-config.frozen.json")
[[ "${limits}" == '[0,0,0,0]' ]]
REMOTE
}

wait_for_bootstrap_replication() {
  ssh "${CONTROL_HOST}" env BULK_ROOT="${BULK_ROOT}" bash -s <<'REMOTE'
set -euo pipefail

readonly pd_url=http://127.0.0.1:2379
readonly evidence="${BULK_ROOT}/evidence/bootstrap"
readonly temporary="${evidence}/replication-ready.tmp.$$"
readonly fragment_regions=$(jq -c \
  '[.fragments[].region_id] | sort' \
  "${evidence}/table-group-create.json")

if [[ "$(jq 'length' <<<"${fragment_regions}")" != 32 ]]; then
  echo "expected 32 Table Group fragment Regions" >&2
  return 1
fi

mkdir -p "${temporary}"
trap 'rm -rf "${temporary}"' EXIT
ready=0
for attempt in $(seq 1 240); do
  curl -fsS "${pd_url}/pd/api/v1/stores" > "${temporary}/pd-stores.json"
  curl -fsS "${pd_url}/pd/api/v1/regions" > "${temporary}/pd-regions.json"
  curl -fsS "${pd_url}/pd/api/v1/operators" > "${temporary}/pd-operators.json"
  for check in pending-peer miss-peer down-peer; do
    curl -fsS "${pd_url}/pd/api/v1/regions/check/${check}" \
      > "${temporary}/pd-${check}.json"
  done

  up_stores=$(jq \
    '[.stores[] | select(.store.state_name == "Up")] | length' \
    "${temporary}/pd-stores.json")
  observed_regions=$(jq --argjson fragment_regions "${fragment_regions}" '
    [.regions[] |
      select(.id as $region_id | $fragment_regions | index($region_id))] |
    length
  ' "${temporary}/pd-regions.json")
  unhealthy_regions=$(jq --argjson fragment_regions "${fragment_regions}" '
    [.regions[] |
      select(.id as $region_id | $fragment_regions | index($region_id)) |
      select(
        (.peers | length) != 3 or
        (.pending_peers // [] | length) != 0 or
        (.down_peers // [] | length) != 0 or
        (.leader.store_id // 0) == 0
      )] |
    length
  ' "${temporary}/pd-regions.json")
  operators=$(jq 'length' "${temporary}/pd-operators.json")
  pending=$(jq -r .count "${temporary}/pd-pending-peer.json")
  missing=$(jq -r .count "${temporary}/pd-miss-peer.json")
  down=$(jq -r .count "${temporary}/pd-down-peer.json")

  if [[ "${up_stores}" == 3 && "${observed_regions}" == 32 && \
      "${unhealthy_regions}" == 0 && "${operators}" == 0 && \
      "${pending}" == 0 && "${missing}" == 0 && "${down}" == 0 ]]; then
    ready=1
    break
  fi
  sleep 0.5
done

if [[ "${ready}" != 1 ]]; then
  printf 'bootstrap replication did not converge: stores=%s observed=%s unhealthy=%s operators=%s pending=%s missing=%s down=%s\n' \
    "${up_stores}" "${observed_regions}" "${unhealthy_regions}" \
    "${operators}" "${pending}" "${missing}" "${down}" >&2
  jq --argjson fragment_regions "${fragment_regions}" '
    [.regions[] |
      select(.id as $region_id | $fragment_regions | index($region_id)) |
      select(
        (.peers | length) != 3 or
        (.pending_peers // [] | length) != 0 or
        (.down_peers // [] | length) != 0 or
        (.leader.store_id // 0) == 0
      )]
  ' "${temporary}/pd-regions.json" >&2
  exit 1
fi

for artifact in \
  pd-stores.json \
  pd-regions.json \
  pd-operators.json \
  pd-pending-peer.json \
  pd-miss-peer.json \
  pd-down-peer.json; do
  install -m 0644 "${temporary}/${artifact}" \
    "${evidence}/replication-ready.${artifact}"
done
jq -n \
  --argjson fragment_regions "${fragment_regions}" \
  --argjson stores "${up_stores}" \
  --argjson regions "${observed_regions}" \
  '{
    schema_version:"1.0",
    fragment_regions:$fragment_regions,
    stores_up:$stores,
    fragment_regions_ready:$regions,
    replicas:3,
    pending_peers:0,
    missing_peers:0,
    down_peers:0,
    operators:0,
    result:"passed"
  }' > "${evidence}/replication-ready.json"
REMOTE
}

stop_bootstrap_cse() {
  local host
  local -a pids=()
  for host in "${CSE_HOSTS[@]}"; do
    ssh "${host}" \
      "sudo systemctl stop ${BOOTSTRAP_CSE_UNIT}.service; \
       sudo systemctl reset-failed ${BOOTSTRAP_CSE_UNIT}.service 2>/dev/null || true" &
    pids+=("$!")
  done
  local pid
  for pid in "${pids[@]}"; do
    wait "${pid}"
  done
}

restart_active_candidate() {
  CANDIDATE_ROOT="${BULK_ROOT}" \
    LEADER_LAYOUT="${runtime_leader_layout}" \
    RECOVERY_LEADER_BINDINGS_CSV="${runtime_recovery_leader_bindings}" \
    bash "${RESTART_SCRIPT}"
}

run_ddl_command() {
  local command=$1
  local database=$2
  ssh "${CONTROL_HOST}" env \
    BULK_ROOT="${BULK_ROOT}" \
    SYSBENCH_BINARY="${SYSBENCH_BINARY}" \
    COMMAND="${command}" \
    DATABASE="${database}" \
    bash -s <<'REMOTE'
set -euo pipefail

readonly evidence="${BULK_ROOT}/evidence/empty-dataset"
mkdir -p "${evidence}"
cd "${BULK_ROOT}/harness"
/usr/bin/time -p -o "${evidence}/${COMMAND}.time" \
  "${SYSBENCH_BINARY}" prepare.lua \
  --db-driver=mysql --mysql-host=127.0.0.1 --mysql-port=6000 \
  --mysql-user=root --mysql-password= --mysql-db="${DATABASE}" --mysql-ssl=off \
  --threads=1 --tables=32 --table_size=10000000 \
  --table_group_routing=on "${COMMAND}" \
  > "${evidence}/${COMMAND}.raw" 2>&1
REMOTE
}

record_empty_dataset() {
  ssh "${CONTROL_HOST}" env \
    BULK_ROOT="${BULK_ROOT}" THREADS="${threads}" bash -s <<'REMOTE'
set -euo pipefail

readonly evidence="${BULK_ROOT}/evidence/empty-dataset"
LOG_FILE="${evidence}/inspection-before-warmup.log" \
  "${BULK_ROOT}/bin/cse-ctl" table-group inspect \
  --pd http://127.0.0.1:2379 \
  --keyspace-id 1 \
  --table-group-id 600000001 \
  --expected-database sbtest \
  --scan-page-keys 4096 \
  > "${evidence}/inspection-before-warmup.json" \
  2> "${evidence}/inspection-before-warmup.stderr"
jq -e '
  .catalog.state == "ready" and
  .catalog.tables == 32 and
  .catalog.secondary_indexes == 32 and
  .keys.rows == 0 and
  .keys.secondary_indexes == 0 and
  .keys.decode_rejections == 0 and
  (.rows_by_table | length) == 0
' "${evidence}/inspection-before-warmup.json" >/dev/null
jq -n \
  --argjson threads "${THREADS}" \
  '{
    schema_version:"1.0",
    database:"sbtest",
    tables:32,
    rows_before_warmup:0,
    threads:$threads,
    isolation:"fresh-pd-and-cse-runtime",
    pre_workload_commands:["create_database","prepare_ddl"],
    result:"passed"
  }' > "${evidence}/empty-dataset.json"
sha256sum \
  "${evidence}/create_database.raw" \
  "${evidence}/prepare_ddl.raw" \
  "${evidence}/inspection-before-warmup.json" \
  "${evidence}/inspection-before-warmup.log" \
  "${evidence}/inspection-before-warmup.stderr" \
  "${BULK_ROOT}/harness/verification.json" \
  > "${evidence}/inputs.sha256"
REMOTE
}

run_bulk_insert() {
  ssh "${CONTROL_HOST}" mkdir -p "${control_dir}"
  remote_command=(
    sudo systemd-run
    "--unit=${runner_unit}"
    "--description=fresh-candidate-bulk-insert-t${threads}"
    --property=User=ec2-user
    --property=Group=ec2-user
    --property=LimitNOFILE=1048576
    "--property=WorkingDirectory=${BULK_ROOT}/harness"
    "--property=StandardOutput=append:${runner_log}"
    "--property=StandardError=append:${runner_log}"
    /usr/bin/python3
    "${BULK_ROOT}/harness/sysbench_runner.py"
    --topology candidate
    --sysbench-binary "${SYSBENCH_BINARY}"
    --harness-dir "${BULK_ROOT}/harness"
    --evidence-root "${BULK_ROOT}/evidence/bulk-insert"
    --mysql-host 127.0.0.1
    --mysql-port 6000
    --mysql-db sbtest
    --routing on
    --pd-config-url http://127.0.0.1:2379/pd/api/v1/config
    --candidate-leader-layout "${runtime_leader_layout}"
    --workload bulk_insert.lua
    --threads "${threads}"
    --profile-endpoint cse1=http://172.31.37.44:20180
    --profile-endpoint cse2=http://172.31.40.73:20180
    --profile-endpoint cse3=http://172.31.35.208:20180
    --snapshot-endpoint cse1-metrics=http://172.31.37.44:20180/metrics
    --snapshot-endpoint cse2-metrics=http://172.31.40.73:20180/metrics
    --snapshot-endpoint cse3-metrics=http://172.31.35.208:20180/metrics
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
      "systemctl show ${runner_unit}.service --value --property=ActiveState")
    case "${state}" in
      active | activating | deactivating) sleep 10 ;;
      *) break ;;
    esac
  done

  result=$(ssh "${CONTROL_HOST}" \
    "systemctl show ${runner_unit}.service --value --property=Result")
  if [[ "${result}" != success ]]; then
    ssh "${CONTROL_HOST}" "tail -80 ${runner_log}" >&2
    echo "candidate bulk_insert failed: unit=${runner_unit} result=${result}" >&2
    return 1
  fi
  ssh "${CONTROL_HOST}" "tail -20 ${runner_log}"
}

stop_existing_topologies
materialize_fresh_root
start_pd
start_all_bootstrap_cse
runtime_recovery_leader_bindings=$(capture_runtime_store_mapping)
create_keyspace_and_table_group
freeze_pd_schedulers
wait_for_bootstrap_replication
stop_bootstrap_cse
restart_active_candidate
run_ddl_command create_database ""
restart_active_candidate
run_ddl_command prepare_ddl sbtest
restart_active_candidate
record_empty_dataset
run_bulk_insert
echo "candidate bulk_insert passed: root=${BULK_ROOT} threads=${threads} log=${runner_log}"
