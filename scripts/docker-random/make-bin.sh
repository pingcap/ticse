#!/bin/bash

set -euo pipefail

# Run with RELEASE=0 to test on debug build.
RELEASE="${RELEASE:-1}"

PWD=$(pwd)
TARGET_BIN="$PWD"/random-bin

BUILD_FLAG=""
TARGET_PATH="target/debug/deps"
if [ "$RELEASE" -eq 1 ]; then
    BUILD_FLAG="$BUILD_FLAG --release"
    TARGET_PATH="target/release/deps"
fi

cd ../..

EXECUTABLE=$(cargo test $BUILD_FLAG -p tests --test random --no-run --message-format=json | grep -E -o "$TARGET_PATH"'/random-[a-z0-9]+' | tail -1)
if [ -z "$EXECUTABLE" ]; then
    echo "Failed to find executable"
    exit 1
fi

# "rm" + "cp" to avoid target text file busy.
# "|| true" to avoid error if file does not exist.
rm "$TARGET_BIN" || true
cp "$EXECUTABLE" "$TARGET_BIN"
ls -l "$TARGET_BIN"
