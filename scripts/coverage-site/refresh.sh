#!/usr/bin/env bash

set -euo pipefail

site_root=${COVERAGE_SITE_ROOT:-/workspace/public}
storage_root="${site_root}/storage"
bucket=${MINIO_BUCKET:-pingyu-cse-coverage}
object_prefix=${COVERAGE_OBJECT_PREFIX:-coverage}
site_title=${COVERAGE_SITE_TITLE:-Cloud Storage Engine Coverage History}

if [[ -z "${MINIO_ENDPOINT:-}" ]]; then
    echo "MINIO_ENDPOINT is required" >&2
    exit 1
fi

if [[ -z "${MINIO_ACCESS_KEY_ID:-}" || -z "${MINIO_SECRET_ACCESS_KEY:-}" ]]; then
    echo "MINIO_ACCESS_KEY_ID and MINIO_SECRET_ACCESS_KEY are required" >&2
    exit 1
fi

mkdir -p "${storage_root}" "${site_root}/latest"

export AWS_ACCESS_KEY_ID="${MINIO_ACCESS_KEY_ID}"
export AWS_SECRET_ACCESS_KEY="${MINIO_SECRET_ACCESS_KEY}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
export AWS_EC2_METADATA_DISABLED="${AWS_EC2_METADATA_DISABLED:-true}"

source_path="s3://${bucket}"
if [[ -n "${object_prefix}" ]]; then
    source_path="${source_path}/${object_prefix%/}"
fi

aws s3 sync \
    "${source_path}" \
    "${storage_root}" \
    --delete \
    --endpoint-url "${MINIO_ENDPOINT}" \
    --only-show-errors

python3 /workspace/generate_index.py \
    --site-root "${site_root}" \
    --storage-root "${storage_root}" \
    --storage-base-path "/storage" \
    --site-title "${site_title}"
