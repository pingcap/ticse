#!/bin/bash

# To daily run:
# crontab -e
# 0 0 * * * /data/nvme0n1/pingyu/workspace/cloud-storage-engine/scripts/docker-random/tidb.sh >> /tmp/random-tidb.log 2>&1

set -xeuo pipefail

echo "================== Radnom Test for TiDB $(date) =================="

source "$HOME/.cargo/env"

CWD=$(dirname "$(realpath -s $0)")
cd "$CWD" || exit 1

./docker-stop-random.sh --test with_tidb

git pull
git merge origin/cloud-engine --signoff
./make-bin.sh


CONCURRENCY=4 MEMORY=8g \
    ./docker-run-random.sh \
    --path-with-postfix \
    --keep-tmp-on-error \
    --test with_tidb \
    --log-path /data/nvme1n1/pingyu/random/tidb-logs \
    --tmp-path /data/nvme1n1/pingyu/random/tidb-tmp
