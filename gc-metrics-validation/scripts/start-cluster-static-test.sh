#!/usr/bin/env bash
#
# Static contract checks for the playground-backed cluster starter.

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
START_SCRIPT="${SCRIPT_DIR}/../start-gc-metrics-cluster.sh"

require_pattern() {
    local pattern="$1"

    if ! grep -Eq -- "${pattern}" "${START_SCRIPT}"; then
        echo "missing expected pattern in start-gc-metrics-cluster.sh: ${pattern}" >&2
        exit 1
    fi
}

require_pattern 'TIUP_PLAYGROUND_VERSION=.*nightly'
require_pattern 'playground:\$\{TIUP_PLAYGROUND_VERSION\}'
require_pattern '--mode[= ]tidb-x'
require_pattern '--tikv\.worker\.binpath'
require_pattern 'start_minio'
require_pattern 'nohup'
require_pattern 'import-tikv-dashboard\.sh'
require_pattern '--provisioned-dashboard-file'
require_pattern 'metrics/grafana/tikv_details\.json'
require_pattern 'GRAFANA_URL'
require_pattern 'GRAFANA_DASHBOARD_URL'
require_pattern 'MINIO_CONTAINER_NAME'

echo "start cluster static contract passed"
