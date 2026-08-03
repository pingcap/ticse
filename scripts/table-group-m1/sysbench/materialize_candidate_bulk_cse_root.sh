#!/usr/bin/env bash
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

set -euo pipefail

: "${SOURCE_ROOT:?SOURCE_ROOT must be set}"
: "${BULK_ROOT:?BULK_ROOT must be set}"

mkdir -p "${BULK_ROOT}"/{bin,config,logs,runtime}
ln -sfn "${SOURCE_ROOT}/bin/tikv-server" "${BULK_ROOT}/bin/tikv-server"
sed "s#${SOURCE_ROOT}#${BULK_ROOT}#g" \
  "${SOURCE_ROOT}/config/cse.toml" > "${BULK_ROOT}/config/cse.toml"
awk '
  /^\[/ { section = $0 }
  section == "[embedded-sql]" && $1 == "enabled" {
    print "enabled = false"
    next
  }
  section == "[embedded-sql]" && $1 == "max-connections" {
    print "max-connections = 16"
    next
  }
  section == "[embedded-sql]" && $1 == "max-prepared-statements" {
    print "max-prepared-statements = 256"
    next
  }
  section == "[embedded-sql.sysbench]" && $1 == "enabled" {
    print "enabled = false"
    next
  }
  { print }
' "${BULK_ROOT}/config/cse.toml" > "${BULK_ROOT}/config/cse.bootstrap.toml"

require_config_value() {
  local section=$1
  local key=$2
  local expected=$3
  local actual
  actual=$(awk -v target="[${section}]" -v key="${key}" '
    /^\[/ { section = $0 }
    section == target && $1 == key { print $3; found = 1; exit }
    END { if (!found) exit 1 }
  ' "${BULK_ROOT}/config/cse.bootstrap.toml")
  if [[ "${actual}" != "${expected}" ]]; then
    echo "expected [${section}] ${key} = ${expected}, got ${actual}" >&2
    return 1
  fi
}

require_config_value embedded-sql enabled false
require_config_value embedded-sql max-connections 16
require_config_value embedded-sql max-prepared-statements 256
require_config_value embedded-sql.sysbench enabled false
