#!/usr/bin/env bash

set -Eeuo pipefail

usage() {
    echo "Usage: $0 <url> <name> <timeout_seconds>" >&2
}

main() {
    if [[ "$#" -ne 3 ]]; then
        usage
        exit 2
    fi

    local url="$1"
    local name="$2"
    local timeout_seconds="$3"
    local deadline
    local err_file
    local status
    local last_error

    if ! [[ "${timeout_seconds}" =~ ^[0-9]+$ ]]; then
        echo "timeout_seconds must be a non-negative integer: ${timeout_seconds}" >&2
        exit 2
    fi

    deadline=$((SECONDS + timeout_seconds))
    err_file="$(mktemp "${TMPDIR:-/tmp}/wait-http.XXXXXXXXXX")"
    last_error="no attempts completed"
    trap 'rm -f "${err_file}"' EXIT

    while ((SECONDS <= deadline)); do
        if status="$(curl -sS -o /dev/null -w "%{http_code}" "${url}" 2>"${err_file}")"; then
            if [[ "${status}" =~ ^[23][0-9][0-9]$ ]]; then
                echo "${name} is ready"
                exit 0
            fi
            last_error="HTTP status ${status}"
        else
            last_error="$(<"${err_file}")"
            [[ -n "${last_error}" ]] || last_error="curl failed without stderr"
        fi
        sleep 1
    done

    echo "Timed out waiting for ${name} at ${url}" >&2
    echo "${last_error}" >&2
    exit 1
}

main "$@"
