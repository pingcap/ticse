#!/usr/bin/env bash

set -euo pipefail

script_dir=$(dirname "$(realpath "$0")")
repo_root=$(realpath "$script_dir/../..")
generator="$repo_root/.agents/skills/random-test-report/scripts/generate_random_test_report.py"

: "${RANDOM_TEST_LOGS_PATH:?RANDOM_TEST_LOGS_PATH must be set}"

usage() {
    printf '%s\n' "Usage: $(basename "$0") [--since <absolute time>] [--until <absolute time>]"
}

since=""
until=""

while (($#)); do
    case "$1" in
        --help)
            usage
            exit 0
            ;;
        --since)
            if (($# < 2)) || [[ -z "$2" || "$2" == --* ]]; then
                printf '%s\n' "--since requires an absolute time" >&2
                exit 2
            fi
            since="$2"
            shift 2
            ;;
        --until)
            if (($# < 2)) || [[ -z "$2" || "$2" == --* ]]; then
                printf '%s\n' "--until requires an absolute time" >&2
                exit 2
            fi
            until="$2"
            shift 2
            ;;
        *)
            printf '%s\n' "unknown option: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

generator_args=("$RANDOM_TEST_LOGS_PATH" --repo-root "$repo_root")
if [[ -n "$since" || -n "$until" ]]; then
    if [[ -n "$since" ]]; then
        generator_args+=(--since "$since")
    fi
    if [[ -n "$until" ]]; then
        generator_args+=(--until "$until")
    fi
else
    previous_day=$(date -d 'yesterday' +%F)
    generator_args+=(--since "$previous_day 00:00:00" --until "$previous_day 23:59:59")
fi

exec python3 "$generator" "${generator_args[@]}"
