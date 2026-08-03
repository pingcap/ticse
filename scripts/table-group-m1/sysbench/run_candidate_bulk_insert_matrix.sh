#!/usr/bin/env bash
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

set -euo pipefail

readonly SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

for threads in 16 32; do
  "${SCRIPT_DIR}/run_candidate_bulk_insert_scenario.sh" "${threads}"
done
