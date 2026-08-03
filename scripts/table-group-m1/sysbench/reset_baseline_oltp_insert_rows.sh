#!/usr/bin/env bash
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

set -euo pipefail

readonly CONTROL_HOST="${CONTROL_HOST:-i4i-test-4}"
readonly BASELINE_ROOT="${BASELINE_ROOT:-/mnt/nvme/table-group-m1-compare/baseline}"
readonly DATABASE="${DATABASE:-sbtest_baseline}"
readonly TABLES=32
readonly TABLE_SIZE=10000000
readonly DELETE_BATCH_ROWS=10000
readonly DELETE_WORKERS=8
readonly stamp="$(date -u +%Y%m%dT%H%M%SZ)"
readonly evidence_dir="${BASELINE_ROOT}/evidence/reset-oltp-insert-${stamp}"

ssh "${CONTROL_HOST}" env \
  DATABASE="${DATABASE}" \
  TABLES="${TABLES}" \
  TABLE_SIZE="${TABLE_SIZE}" \
  DELETE_BATCH_ROWS="${DELETE_BATCH_ROWS}" \
  DELETE_WORKERS="${DELETE_WORKERS}" \
  EVIDENCE_DIR="${evidence_dir}" \
  bash -s <<'REMOTE'
set -euo pipefail

readonly mysql=(mariadb --protocol=tcp -h127.0.0.1 -P6000 -uroot -Nse)

mkdir -p "${EVIDENCE_DIR}/tables"
started_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
start_epoch=$(date +%s)

stores=$(curl -fsS http://127.0.0.1:2379/pd/api/v1/stores)
[[ "$(jq '[.stores[] | select(.store.state_name == "Up")] | length' <<<"${stores}")" == 3 ]]
jq . <<<"${stores}" > "${EVIDENCE_DIR}/pd-stores.before.json"

for endpoint in 172.31.37.44:2380 172.31.40.73:2380 172.31.35.208:2380; do
  curl -fsS "http://${endpoint}/status" >/dev/null
done
curl -fsS http://127.0.0.1:3080/api/debug/health \
  > "${EVIDENCE_DIR}/tiproxy-health.before.json"

for table in $(seq 1 "${TABLES}"); do
  count=$("${mysql[@]}" \
    "SELECT COUNT(*) FROM \`${DATABASE}\`.\`sbtest${table}\` WHERE id < 1 OR id > ${TABLE_SIZE}")
  printf '%s\t%s\n' "${table}" "${count}"
done > "${EVIDENCE_DIR}/out-of-range-rows.before.tsv"

cleanup_table() {
  local table=$1
  local affected
  local deleted=0

  while true; do
    affected=$("${mysql[@]}" \
      "DELETE FROM \`${DATABASE}\`.\`sbtest${table}\` WHERE id < 1 OR id > ${TABLE_SIZE} LIMIT ${DELETE_BATCH_ROWS}; SELECT ROW_COUNT()")
    [[ "${affected}" =~ ^[0-9]+$ ]]
    ((affected <= DELETE_BATCH_ROWS))
    deleted=$((deleted + affected))
    if ((affected == 0)); then
      break
    fi
  done
  printf '%s\t%s\n' "${table}" "${deleted}"
}

pids=()
for table in $(seq 1 "${TABLES}"); do
  cleanup_table "${table}" > "${EVIDENCE_DIR}/tables/${table}.cleanup.tsv" &
  pids+=("$!")
  if ((${#pids[@]} == DELETE_WORKERS)); then
    for pid in "${pids[@]}"; do
      wait "${pid}"
    done
    pids=()
  fi
done
for pid in "${pids[@]}"; do
  wait "${pid}"
done
sort -n -k1,1 "${EVIDENCE_DIR}"/tables/*.cleanup.tsv \
  > "${EVIDENCE_DIR}/deleted-rows.tsv"

for table in $(seq 1 "${TABLES}"); do
  read -r out_of_range positive total < <("${mysql[@]}" \
    "SELECT SUM(id < 1 OR id > ${TABLE_SIZE}), SUM(id BETWEEN 1 AND ${TABLE_SIZE}), COUNT(*) FROM \`${DATABASE}\`.\`sbtest${table}\`")
  [[ "${out_of_range}" == 0 ]]
  [[ "${positive}" == "${TABLE_SIZE}" ]]
  [[ "${total}" == "${TABLE_SIZE}" ]]
  printf '%s\t%s\t%s\t%s\n' "${table}" "${out_of_range}" "${positive}" "${total}"
done > "${EVIDENCE_DIR}/rows.after.tsv"

out_of_range_before=$(awk '{sum += $2} END {printf "%.0f", sum}' \
  "${EVIDENCE_DIR}/out-of-range-rows.before.tsv")
deleted=$(awk '{sum += $2} END {printf "%.0f", sum}' \
  "${EVIDENCE_DIR}/deleted-rows.tsv")
out_of_range_after=$(awk '{sum += $2} END {printf "%.0f", sum}' \
  "${EVIDENCE_DIR}/rows.after.tsv")
after_positive=$(awk '{sum += $3} END {printf "%.0f", sum}' \
  "${EVIDENCE_DIR}/rows.after.tsv")
[[ "${out_of_range_before}" == "${deleted}" ]]
[[ "${out_of_range_after}" == 0 ]]
[[ "${after_positive}" == $((TABLES * TABLE_SIZE)) ]]

for endpoint in pending-peer miss-peer down-peer; do
  response=$(curl -fsS "http://127.0.0.1:2379/pd/api/v1/regions/check/${endpoint}")
  [[ "$(jq '.count // (.regions | length)' <<<"${response}")" == 0 ]]
  jq . <<<"${response}" > "${EVIDENCE_DIR}/pd-${endpoint}.after.json"
done
operators=$(curl -fsS http://127.0.0.1:2379/pd/api/v1/operators)
[[ "$(jq 'length' <<<"${operators}")" == 0 ]]
jq . <<<"${operators}" > "${EVIDENCE_DIR}/pd-operators.after.json"
curl -fsS http://127.0.0.1:2379/pd/api/v1/stores | jq . \
  > "${EVIDENCE_DIR}/pd-stores.after.json"

ended_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
elapsed_seconds=$(($(date +%s) - start_epoch))
jq -n \
  --arg started_at "${started_at}" \
  --arg ended_at "${ended_at}" \
  --arg database "${DATABASE}" \
  --argjson elapsed_seconds "${elapsed_seconds}" \
  --argjson tables "${TABLES}" \
  --argjson rows_per_table "${TABLE_SIZE}" \
  --argjson delete_batch_rows "${DELETE_BATCH_ROWS}" \
  --argjson delete_workers "${DELETE_WORKERS}" \
  --argjson out_of_range_rows_before "${out_of_range_before}" \
  --argjson deleted_rows "${deleted}" \
  --argjson out_of_range_rows_after "${out_of_range_after}" \
  --argjson positive_rows_after "${after_positive}" \
  '{
    schema_version: "1.0",
    kind: "baseline-oltp-insert-keyspace-reset",
    result: "passed",
    started_at: $started_at,
    ended_at: $ended_at,
    elapsed_seconds: $elapsed_seconds,
    database: $database,
    tables: $tables,
    rows_per_table: $rows_per_table,
    delete_batch_rows: $delete_batch_rows,
    delete_workers: $delete_workers,
    out_of_range_rows_before: $out_of_range_rows_before,
    deleted_rows: $deleted_rows,
    out_of_range_rows_after: $out_of_range_rows_after,
    positive_rows_after: $positive_rows_after
  }' > "${EVIDENCE_DIR}/summary.json"

cat "${EVIDENCE_DIR}/summary.json"
REMOTE

echo "baseline oltp_insert keyspace reset passed: evidence=${evidence_dir}"
