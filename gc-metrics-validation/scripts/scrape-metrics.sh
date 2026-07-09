#!/usr/bin/env bash

set -Eeuo pipefail

usage() {
    echo "Usage: $0 http://127.0.0.1:20180/metrics output/metrics.txt" >&2
}

main() {
    local url
    local output
    local output_dir
    local tmp_file

    if [[ "$#" -ne 2 ]]; then
        usage
        exit 2
    fi

    url="$1"
    output="$2"
    output_dir="$(dirname "${output}")"

    mkdir -p "${output_dir}"
    tmp_file="$(mktemp "${output_dir}/.metrics.XXXXXXXXXX")"
    trap 'rm -f "${tmp_file}"' EXIT

    curl -fsSL "${url}" >"${tmp_file}"
    mv "${tmp_file}" "${output}"
    trap - EXIT
}

main "$@"
