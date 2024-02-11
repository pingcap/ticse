#!/bin/bash

# To daily run:
# crontab -e
# 0 0 * * * cd /.../cloud-storage-engine/scripts/docker-random/ && ./tidb.sh &>>tidb.log &

set -xeuo pipefail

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
