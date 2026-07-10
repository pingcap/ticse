#!/usr/bin/env bash
#
# Import the TiKV Details dashboard from the current worktree into playground Grafana.

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

GRAFANA_URL="${GRAFANA_URL:-http://127.0.0.1:3000}"
GRAFANA_USER="${GRAFANA_USER:-admin}"
GRAFANA_PASSWORD="${GRAFANA_PASSWORD:-admin}"
GRAFANA_DATASOURCE="${GRAFANA_DATASOURCE:-Test-Cluster}"
GRAFANA_DASHBOARD_QUERY="${GRAFANA_DASHBOARD_QUERY:-Test-Cluster-TiKV-Details}"
GRAFANA_DASHBOARD_UID="${GRAFANA_DASHBOARD_UID:-RDVQiEzZz}"
TIKV_DASHBOARD_FILE="${TIKV_DASHBOARD_FILE:-${REPO_ROOT}/metrics/grafana/tikv_details.json}"
GRAFANA_PROVISIONED_DASHBOARD_FILE="${GRAFANA_PROVISIONED_DASHBOARD_FILE:-}"

rendered_dashboard_file=""

die() {
    echo "Error: $*" >&2
    exit 1
}

require_command() {
    local name="$1"

    command -v "${name}" >/dev/null 2>&1 || die "required command not found: ${name}"
}

usage() {
    cat <<EOF
Usage: $0 [--grafana-url URL] [--dashboard-file PATH] [--datasource NAME]
         [--provisioned-dashboard-file PATH]

Imports the current worktree's metrics/grafana/tikv_details.json into a local
tiup playground Grafana instance. Authentication defaults to admin/admin and can
be overridden with GRAFANA_USER and GRAFANA_PASSWORD.
EOF
}

parse_args() {
    while (($# > 0)); do
        case "$1" in
        --grafana-url)
            (($# >= 2)) || die "--grafana-url requires a value"
            GRAFANA_URL="$2"
            shift 2
            ;;
        --dashboard-file)
            (($# >= 2)) || die "--dashboard-file requires a value"
            TIKV_DASHBOARD_FILE="$2"
            shift 2
            ;;
        --datasource)
            (($# >= 2)) || die "--datasource requires a value"
            GRAFANA_DATASOURCE="$2"
            shift 2
            ;;
        --provisioned-dashboard-file)
            (($# >= 2)) || die "--provisioned-dashboard-file requires a value"
            GRAFANA_PROVISIONED_DASHBOARD_FILE="$2"
            shift 2
            ;;
        -h | --help)
            usage
            exit 0
            ;;
        *)
            die "unknown argument: $1"
            ;;
        esac
    done
}

cleanup() {
    if [[ -n "${rendered_dashboard_file}" ]]; then
        rm -f "${rendered_dashboard_file}"
    fi
}

grafana_api() {
    local path="$1"

    curl -fsSL \
        -u "${GRAFANA_USER}:${GRAFANA_PASSWORD}" \
        "${GRAFANA_URL}${path}"
}

find_folder_id() {
    grafana_api "/api/search?query=${GRAFANA_DASHBOARD_QUERY}" |
        jq -r --arg uid "${GRAFANA_DASHBOARD_UID}" '
            (map(select(.uid == $uid))[0].folderId // 0)
        '
}

render_dashboard() {
    rendered_dashboard_file="$(mktemp "${TMPDIR:-/tmp}/gc-metrics-tikv-dashboard.XXXXXXXXXX.json")"

    jq --arg datasource "${GRAFANA_DATASOURCE}" '
        walk(
            if type == "string" then
                gsub("\\$\\{DS_TEST-CLUSTER\\}"; $datasource)
            else
                .
            end
        ) | .id = null
    ' "${TIKV_DASHBOARD_FILE}" >"${rendered_dashboard_file}"
}

dashboard_url() {
    local url

    url="$(grafana_api "/api/dashboards/uid/${GRAFANA_DASHBOARD_UID}" | jq -r '.meta.url // empty')"
    [[ -n "${url}" ]] || die "Grafana dashboard ${GRAFANA_DASHBOARD_UID} is not available after import"

    printf '%s%s\n' "${GRAFANA_URL}" "${url}"
}

reload_provisioned_dashboard() {
    local tmp_file

    [[ -n "${GRAFANA_PROVISIONED_DASHBOARD_FILE}" ]] || return 1
    [[ -f "${GRAFANA_PROVISIONED_DASHBOARD_FILE}" ]] ||
        die "provisioned Grafana dashboard file not found: ${GRAFANA_PROVISIONED_DASHBOARD_FILE}"

    tmp_file="${GRAFANA_PROVISIONED_DASHBOARD_FILE}.tmp"
    cp "${rendered_dashboard_file}" "${tmp_file}"
    mv "${tmp_file}" "${GRAFANA_PROVISIONED_DASHBOARD_FILE}"

    curl -fsSL \
        -u "${GRAFANA_USER}:${GRAFANA_PASSWORD}" \
        -X POST \
        "${GRAFANA_URL}/api/admin/provisioning/dashboards/reload" >/dev/null

    dashboard_url
}

import_dashboard() {
    local folder_id="$1"
    local response
    local imported_url

    response="$(
        jq -n \
            --slurpfile dashboard "${rendered_dashboard_file}" \
            --arg datasource "${GRAFANA_DATASOURCE}" \
            --argjson folderId "${folder_id}" \
            '{
                dashboard: ($dashboard[0] | .id = null),
                overwrite: true,
                folderId: $folderId,
                inputs: [
                    {
                        name: "DS_TEST-CLUSTER",
                        type: "datasource",
                        pluginId: "prometheus",
                        value: $datasource
                    }
                ]
            }' |
            curl -fsSL \
                -u "${GRAFANA_USER}:${GRAFANA_PASSWORD}" \
                -H 'Content-Type: application/json' \
                -X POST \
                -d @- \
                "${GRAFANA_URL}/api/dashboards/import"
    )"

    imported_url="$(jq -r '.importedUrl // .url // empty' <<<"${response}")"
    [[ -n "${imported_url}" ]] || die "Grafana import response did not include a dashboard URL: ${response}"

    if [[ "${imported_url}" == http://* || "${imported_url}" == https://* ]]; then
        printf '%s\n' "${imported_url}"
        return
    fi

    printf '%s%s\n' "${GRAFANA_URL}" "${imported_url}"
}

main() {
    local folder_id

    trap cleanup EXIT
    parse_args "$@"
    require_command curl
    require_command jq
    [[ -f "${TIKV_DASHBOARD_FILE}" ]] || die "TiKV dashboard file not found: ${TIKV_DASHBOARD_FILE}"

    render_dashboard
    if reload_provisioned_dashboard; then
        return
    fi

    folder_id="$(find_folder_id)"
    [[ "${folder_id}" =~ ^[0-9]+$ ]] || die "invalid Grafana folder id: ${folder_id}"

    import_dashboard "${folder_id}"
}

main "$@"
