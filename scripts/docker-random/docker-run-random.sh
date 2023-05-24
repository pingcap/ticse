#!/bin/bash

set -euo pipefail

CONCURRENCY=8
PWD=$(pwd)

for((i=0;i<"$CONCURRENCY";i++)); do
  docker run --name random-all-$i --cpus="8" --memory="10g" -itd -v "$PWD":/random ubuntu:20.04 /bin/sh /random/run-random.sh $i
done
