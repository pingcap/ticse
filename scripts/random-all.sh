#!/usr/bin/env bash

mkdir -p random_logs

for i in {1..1000}; do
    TMPDIR=$(pwd)"/random_tmp/$i"
    export TMPDIR
    mkdir -p "$TMPDIR"

    export MALLOC_CONF="prof_leak:true,prof:true,lg_prof_interval:30,prof_final:true,prof_prefix:$TMPDIR/jeprof.out"

    # cargo test -p tests --test random test_random_all >random_logs/random_all_"$i".log 2>&1
    scripts/docker-random/random-bin test_random_all >random_logs/random_all_"$i".log 2>&1
    if grep -q 'TEST SUCCEED' random_logs/random_all_"$i".log; then
        echo -n "$i "
        grep 'TEST SUCCEED' random_logs/random_all_"$i".log
        rm random_logs/random_all_"$i".log
    fi

    # rm -rf "$TMPDIR" || true
done
