#!/usr/bin/env bash

export DATA_PATH=`pwd`"/random_data"
export RUST_LOG="warn"
export TRACING_LOG="tikv_client=debug"

mkdir -p random_logs "$DATA_PATH"

for i in {1..1000}
do
    cargo test -p tests --test random test_random_all > random_logs/random_all_$i.log 2>&1
    if grep -q 'TEST SUCCEED' random_logs/random_all_$i.log; then
        echo -n "$i "
        grep 'TEST SUCCEED' random_logs/random_all_$i.log;
#        rm random_logs/random_all_$i.log
    fi
done
