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

    python3 - "${row_count}" "${row_payload_bytes}" <<'PY' |
import hashlib
import sys

row_count = int(sys.argv[1])
row_payload_bytes = int(sys.argv[2])

print("USE gc_metrics_validation;")
print(f"DELETE FROM kv_payload WHERE id > {row_count};")
for row_id in range(1, row_count + 1):
    remaining = row_payload_bytes
    chunk_id = 0
    chunks = []
    while remaining > 0:
        digest_size = min(remaining, hashlib.blake2b.MAX_DIGEST_SIZE)
        seed = f"gc-metrics:{row_id}:{chunk_id}".encode("ascii")
        chunks.append(hashlib.blake2b(seed, digest_size=digest_size).hexdigest())
        remaining -= digest_size
        chunk_id += 1
    payload_hex = "".join(chunks)
    print(
        "INSERT INTO kv_payload (id, payload) "
        f"VALUES ({row_id}, UNHEX('{payload_hex}')) "
        "ON DUPLICATE KEY UPDATE payload = VALUES(payload), "
        "updated_at = CURRENT_TIMESTAMP;"
    )
PY
        "${client}" --host="${host}" --port="${port}" -u root >>"${log_file}" 2>&1
}

main "$@"
