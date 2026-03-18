#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MIN_GO_VERSION=${MIN_GO_VERSION:-1.24}

require_cmd() {
    local cmd=$1
    if ! command -v "$cmd" >/dev/null 2>&1; then
        echo "Missing required command: $cmd" >&2
        exit 2
    fi
}

go_version_gte_min() {
    local min_major min_minor major minor ver rest
    min_major=${MIN_GO_VERSION%%.*}
    min_minor=${MIN_GO_VERSION#*.}

    ver=$(go env GOVERSION 2>/dev/null || true)
    if [[ -z "$ver" ]]; then
        ver=$(go version 2>/dev/null | awk '{print $3}' || true)
    fi
    ver=${ver#go}
    major=${ver%%.*}
    rest=${ver#*.}
    minor=${rest%%.*}

    if [[ ! "$major" =~ ^[0-9]+$ || ! "$minor" =~ ^[0-9]+$ ]]; then
        return 1
    fi

    if (( major > min_major )); then
        return 0
    fi
    if (( major == min_major && minor >= min_minor )); then
        return 0
    fi
    return 1
}

for cmd in gh docker python3 node npm curl rg ffmpeg go; do
    require_cmd "$cmd"
done

if ! go_version_gte_min; then
    echo "Go version is too old. Required >= ${MIN_GO_VERSION}, found: $(go version 2>/dev/null || echo unknown)" >&2
    exit 2
fi

(
    cd "$SCRIPT_DIR"
    npm install --no-audit --no-fund
    npx playwright install chromium
)

echo "check-metrics-grafana setup completed."
