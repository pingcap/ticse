#!/usr/bin/env bash

set -euo pipefail

tar -C "${COVERAGE_OUTPUT_DIR}" -czf "${COVERAGE_STAGE_DIR}/${COVERAGE_ARCHIVE_NAME}" .
