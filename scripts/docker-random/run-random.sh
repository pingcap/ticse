#!/bin/bash

set -eu

DOCKER_ID=$1
TESTNAME=$2

export DATA_PATH=/random_data/docker_"$DOCKER_ID"
export RUST_LOG="warn"
export TRACING_LOG="test_cloud_server=info,tikv_client=debug"

mkdir -p /random/logs /random/error-logs "$DATA_PATH"
for i in $(seq -w 1 100000)
do
    LOG=/random/logs/random_"$TESTNAME"_"$i"_"$DOCKER_ID".log
    /random/random-bin test_random_"$TESTNAME" > "$LOG" 2>&1 || true
    if grep -q 'TEST SUCCEED' "$LOG"; then
        grep 'TEST SUCCEED' "$LOG"
        rm "$LOG"
    elif grep -q 'kv_scan timeout' "$LOG"; then
        grep 'kv_scan timeout' "$LOG"
        mv "$LOG" /random/error-logs/
    else
        rm "$LOG"
#        mv "$LOG" /random/error-logs/
    fi
done
