#!/usr/bin/env bash

set -euo pipefail

site_root=${COVERAGE_SITE_ROOT:-/workspace/public}
raw_root="${site_root}/raw"
reports_root="${site_root}/storage/reports"
bucket=${MINIO_BUCKET:-pingyu-coverage}
object_prefix=${COVERAGE_OBJECT_PREFIX:-cse}
site_title=${COVERAGE_SITE_TITLE:-Cloud Storage Engine Coverage History}

if [[ -z "${MINIO_ENDPOINT:-}" ]]; then
    echo "MINIO_ENDPOINT is required" >&2
    exit 1
fi

if [[ -z "${MINIO_ACCESS_KEY_ID:-}" || -z "${MINIO_SECRET_ACCESS_KEY:-}" ]]; then
    echo "MINIO_ACCESS_KEY_ID and MINIO_SECRET_ACCESS_KEY are required" >&2
    exit 1
fi

mkdir -p "${raw_root}" "${reports_root}" "${site_root}/latest"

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
    "${raw_root}" \
    --delete \
    --endpoint-url "${MINIO_ENDPOINT}" \
    --only-show-errors

rm -rf -- "${reports_root}"
mkdir -p "${reports_root}"

shopt -s nullglob
for archive_path in "${raw_root}"/*.tar.gz; do
    archive_name=$(basename "${archive_path}")
    short_sha=${archive_name%.tar.gz}
    report_dir="${reports_root}/${short_sha}"
    mkdir -p "${report_dir}"
    tar -xzf "${archive_path}" -C "${report_dir}"
    if [[ -f "${report_dir}/html/index.html" ]]; then
        shopt -s dotglob nullglob
        for extracted_path in "${report_dir}/html"/*; do
            mv "${extracted_path}" "${report_dir}/"
        done
        shopt -u dotglob nullglob
        rmdir "${report_dir}/html"
    fi
    chmod -R a+rX "${report_dir}"
done
shopt -u nullglob

python3 /workspace/generate_index.py \
    --site-root "${site_root}" \
    --manifest-root "${raw_root}" \
    --report-base-path "/storage/reports" \
    --site-title "${site_title}"
