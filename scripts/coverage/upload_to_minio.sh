#!/usr/bin/env bash

set -euo pipefail

aws s3 cp \
    "${COVERAGE_STAGE_DIR}/${COVERAGE_ARCHIVE_NAME}" \
    "s3://${COVERAGE_BUCKET}/${COVERAGE_ARCHIVE_KEY}" \
    --endpoint-url "${MINIO_ENDPOINT}" \
    --only-show-errors

aws s3 cp \
    "${COVERAGE_STAGE_DIR}/${COVERAGE_MANIFEST_NAME}" \
    "s3://${COVERAGE_BUCKET}/${COVERAGE_MANIFEST_KEY}" \
    --endpoint-url "${MINIO_ENDPOINT}" \
    --only-show-errors
