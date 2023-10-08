#!/bin/bash

set -eu

DOCKER_ID=$1
TESTNAME=$2
DATA_PATH=
mkdir -p /random/logs /random/error-logs

# Uncomment to keep SST files in OSS of error tests.
# DATA_PATH=/random/data_"$DOCKER_ID"
# mkdir -p "$DATA_PATH"

for i in $(seq -w 1 100000)
do
    LOG=/random/logs/random_"$TESTNAME"_"$i"_"$DOCKER_ID".log
    DATA_PATH="$DATA_PATH" /random/random-bin test_random_"$TESTNAME" > "$LOG" 2>&1 || true
    if grep -q 'TEST SUCCEED' "$LOG"; then
        grep 'TEST SUCCEED' "$LOG"
        rm "$LOG"
    else
        mv "$LOG" /random/error-logs/
    fi
done
