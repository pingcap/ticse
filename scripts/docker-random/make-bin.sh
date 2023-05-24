#!/bin/bash

set -euo pipefail

PWD=$(pwd)
TARGET_BIN="$PWD"/random-bin

cd ../..

EXECUTABLE=$(cargo test -p tests --test random --no-run --message-format=json | egrep -E -o 'target/debug/deps/random-[a-z0-9]+' | tail -1)
if [ -z "$EXECUTABLE" ]; then
    echo "Failed to find executable"
    exit 1
fi

cp "$EXECUTABLE" "$TARGET_BIN"
ls -l "$TARGET_BIN"
