#!/usr/bin/env bash

set -Eeuo pipefail

usage() {
    echo "Usage: $0 --host 127.0.0.1 --port 4001 --bytes 262144 --tag keyspace1" >&2
}

select_mysql_client() {
    if command -v mysql >/dev/null 2>&1; then
        command -v mysql
    elif command -v mariadb >/dev/null 2>&1; then
        command -v mariadb
    else
        echo "mysql or mariadb client is required" >&2
        exit 1
    fi
}

require_non_negative_integer() {
    local name="$1"
    local value="$2"

    if ! [[ "${value}" =~ ^[0-9]+$ ]]; then
        echo "${name} must be a non-negative integer: ${value}" >&2
        exit 2
    fi
}

require_option_value() {
    local option="$1"
    local value="${2:-}"

    if [[ -z "${value}" || "${value}" == --* ]]; then
        echo "${option} requires a value" >&2
        usage
        exit 2
    fi
}

main() {
    local host=""
    local port=""
    local target_bytes=""
    local tag=""
    local row_payload_bytes="${ROW_PAYLOAD_BYTES:-8192}"
    local script_dir
    local root_dir
    local output_dir
    local log_file
    local client
    local row_count
    local i

    while [[ "$#" -gt 0 ]]; do
        case "$1" in
            --host)
                require_option_value "$1" "${2:-}"
                host="${2:-}"
                shift 2
                ;;
            --port)
                require_option_value "$1" "${2:-}"
                port="${2:-}"
                shift 2
                ;;
            --bytes)
                require_option_value "$1" "${2:-}"
                target_bytes="${2:-}"
                shift 2
                ;;
            --tag)
                require_option_value "$1" "${2:-}"
                tag="${2:-}"
                shift 2
                ;;
            -h | --help)
                usage
                exit 0
                ;;
            *)
                echo "unknown argument: $1" >&2
                usage
                exit 2
                ;;
        esac
    done

    if [[ -z "${host}" || -z "${port}" || -z "${target_bytes}" || -z "${tag}" ]]; then
        usage
        exit 2
    fi
    require_non_negative_integer "--port" "${port}"
    require_non_negative_integer "--bytes" "${target_bytes}"
    require_non_negative_integer "ROW_PAYLOAD_BYTES" "${row_payload_bytes}"
    if [[ "${row_payload_bytes}" -eq 0 || "${row_payload_bytes}" -gt 16384 ]]; then
        echo "ROW_PAYLOAD_BYTES must be between 1 and 16384: ${row_payload_bytes}" >&2
        exit 2
    fi
    if ! [[ "${tag}" =~ ^[A-Za-z0-9._-]+$ ]]; then
        echo "--tag must contain only letters, numbers, dot, underscore, or hyphen: ${tag}" >&2
        exit 2
    fi

    script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
    root_dir="$(cd "${script_dir}/.." && pwd -P)"
    output_dir="${root_dir}/output"
    log_file="${output_dir}/mysql-${tag}.log"
    client="$(select_mysql_client)"
    row_count=$(((target_bytes + row_payload_bytes - 1) / row_payload_bytes))

    mkdir -p "${output_dir}"
    : >"${log_file}"

    echo "client=${client}" >>"${log_file}"
    echo "host=${host}" >>"${log_file}"
    echo "port=${port}" >>"${log_file}"
    echo "target_bytes=${target_bytes}" >>"${log_file}"
    echo "row_payload_bytes=${row_payload_bytes}" >>"${log_file}"
    echo "row_count=${row_count}" >>"${log_file}"

    "${client}" --host="${host}" --port="${port}" -u root <"${root_dir}/sql/prepare.sql" >>"${log_file}" 2>&1

    {
        echo "USE gc_metrics_validation;"
        printf 'DELETE FROM kv_payload WHERE id > %d;\n' "${row_count}"
        for ((i = 1; i <= row_count; i++)); do
            printf 'INSERT INTO kv_payload (id, payload) VALUES (%d, UNHEX(REPEAT("%02x", %d))) ON DUPLICATE KEY UPDATE payload = VALUES(payload), updated_at = CURRENT_TIMESTAMP;\n' \
                "${i}" "$((i % 256))" "${row_payload_bytes}"
        done
    } | "${client}" --host="${host}" --port="${port}" -u root >>"${log_file}" 2>&1
}

main "$@"
