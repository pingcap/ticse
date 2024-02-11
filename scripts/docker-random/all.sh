#!/bin/bash

# To daily run:
# crontab -e
# 0 0 * * * cd /.../cloud-storage-engine/scripts/docker-random/ && ./tidb.sh &>>tidb.log &

set -xeuo pipefail

CWD=$(dirname "$(realpath -s $0)")
cd "$CWD" || exit 1

./docker-stop-random.sh

git pull
git merge origin/cloud-engine --signoff
./make-bin.sh

CONCURRENCY=8 \
    ./docker-run-random.sh \
    --path-with-postfix \
    --log-path /data/nvme1n1/pingyu/random/all-logs
