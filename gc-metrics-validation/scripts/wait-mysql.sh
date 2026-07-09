#!/usr/bin/env bash

set -Eeuo pipefail

usage() {
    echo "Usage: $0 <host> <port> <name> <timeout_seconds>" >&2
}

main() {
    if [[ "$#" -ne 4 ]]; then
        usage
        exit 2
    fi

    local host="$1"
    local port="$2"
    local name="$3"
    local timeout_seconds="$4"
    local client
    local deadline
    local err_file
    local last_error

    if ! [[ "${timeout_seconds}" =~ ^[0-9]+$ ]]; then
        echo "timeout_seconds must be a non-negative integer: ${timeout_seconds}" >&2
        exit 2
    fi

    if command -v mysql >/dev/null 2>&1; then
        client="$(command -v mysql)"
    elif command -v mariadb >/dev/null 2>&1; then
        client="$(command -v mariadb)"
    else
        echo "mysql or mariadb client is required" >&2
        exit 1
    fi

    deadline=$((SECONDS + timeout_seconds))
    err_file="$(mktemp "${TMPDIR:-/tmp}/wait-mysql.XXXXXXXXXX")"
    last_error="no attempts completed"
    trap 'rm -f "${err_file}"' EXIT

    while ((SECONDS <= deadline)); do
        if "${client}" \
            --batch \
            --skip-column-names \
            --connect-timeout=2 \
            --host="${host}" \
            --port="${port}" \
            -u root \
            -e "SELECT 1" >/dev/null 2>"${err_file}"; then
            echo "${name} is ready"
            exit 0
        fi

        last_error="$(<"${err_file}")"
        [[ -n "${last_error}" ]] || last_error="${client} failed without stderr"
        sleep 1
    done

    echo "Timed out waiting for ${name} at ${host}:${port}" >&2
    echo "${last_error}" >&2
    exit 1
}

main "$@"
