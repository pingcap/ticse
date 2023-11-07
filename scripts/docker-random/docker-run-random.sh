#!/bin/bash

# Usage:
#  CONCURRENCY=8 ./docker-run-random.sh

set -euo pipefail

CONCURRENCY="${CONCURRENCY:-8}"
# Tend to use less CPU to generate more process context switches.
CPU="${CPU:-4}"
MEMORY="${MEMORY:-5g}"

TESTNAME="${TESTNAME:-all}"

HELP=0
DATA_PATH=""

while [[ $# -gt 0 ]]; do
	case "$1" in
	--data-path)
		DATA_PATH="$2"
		shift
		shift
		;;
	--help)
		HELP=1
		shift
		;;
	*)
		HELP=1
		break
		;;
	esac
done

if [ "$HELP" -eq 1 ]; then
	echo "Usage: $0 [OPTIONS]"
	echo "OPTIONS:"
	echo "  --help                     Display this message"
	echo "  --data-path <data path>    Set the path for data generated during tests"
	exit 0
fi

PWD=$(pwd)

DATA_PATH_VOLUME=""
if [ -z "$DATA_PATH" ]; then
  ABSOLUTE_DATA_PATH=$(readlink -f "$DATA_PATH")
  mkdir -p "$ABSOLUTE_DATA_PATH"
  DATA_PATH_VOLUME="-v $ABSOLUTE_DATA_PATH:/random_data"
fi

for((i=0;i<"$CONCURRENCY";i++)); do
  docker run --name random-all-"$i" --cpus="$CPU" --memory="$MEMORY" \
    -itd \
    -v "$PWD":/random \
    $DATA_PATH_VOLUME \
    ubuntu:20.04 \
    /bin/sh /random/run-random.sh "$i" "$TESTNAME"
done
