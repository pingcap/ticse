#!/usr/bin/env bash
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

set -euo pipefail

readonly SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly START_AT="${START_AT:-}"
readonly -a SCENARIOS=(
  "oltp_write_only.lua:16"
  "oltp_write_only.lua:32"
  "oltp_read_write.lua:16"
  "oltp_read_write.lua:32"
  "oltp_read_only.lua:16"
  "oltp_read_only.lua:32"
  "oltp_point_select.lua:16"
  "oltp_point_select.lua:32"
  "select_random_points.lua:16"
  "select_random_points.lua:32"
  "select_random_ranges.lua:16"
  "select_random_ranges.lua:32"
  "oltp_insert.lua:16"
  "oltp_insert.lua:32"
  "oltp_update_index.lua:16"
  "oltp_update_index.lua:32"
  "oltp_update_non_index.lua:16"
  "oltp_update_non_index.lua:32"
)

started=false
if [[ -z "${START_AT}" ]]; then
  started=true
else
  start_found=false
  for scenario in "${SCENARIOS[@]}"; do
    if [[ "${scenario}" == "${START_AT}" ]]; then
      start_found=true
      break
    fi
  done
  if [[ "${start_found}" == false ]]; then
    echo "START_AT is not a populated scenario: ${START_AT}" >&2
    exit 2
  fi
fi

for scenario in "${SCENARIOS[@]}"; do
  if [[ "${started}" == false ]]; then
    if [[ "${scenario}" != "${START_AT}" ]]; then
      continue
    fi
    started=true
  fi
  workload=${scenario%:*}
  threads=${scenario##*:}
  "${SCRIPT_DIR}/run_candidate_populated_scenario.sh" "${workload}" "${threads}"
done
