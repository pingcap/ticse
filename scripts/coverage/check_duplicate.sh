#!/usr/bin/env bash

set -euo pipefail

: "${COVERAGE_BUCKET:?COVERAGE_BUCKET is required}"
: "${COVERAGE_MANIFEST_KEY:?COVERAGE_MANIFEST_KEY is required}"
: "${MINIO_ENDPOINT:?MINIO_ENDPOINT is required}"

if [[ "${GITHUB_EVENT_NAME}" != "schedule" ]]; then
    echo "run=true" >> "$GITHUB_OUTPUT"
    exit 0
fi

if aws s3api head-object \
    --bucket "${COVERAGE_BUCKET}" \
    --key "${COVERAGE_MANIFEST_KEY}" \
    --endpoint-url "${MINIO_ENDPOINT}" \
    >/dev/null 2>&1; then
    echo "run=false" >> "$GITHUB_OUTPUT"
    echo "Coverage manifest ${COVERAGE_MANIFEST_KEY} already exists. Skipping scheduled run."
else
    echo "run=true" >> "$GITHUB_OUTPUT"
fi
