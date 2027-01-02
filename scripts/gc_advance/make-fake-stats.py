#!/usr/bin/env python3
"""Generate a synthetic `gc-advance.sh collect` output directory for gc-plan.py
self-tests. Mirrors the serde kebab-case shape of Vec<ShardStats>.

Scenario: 3 stores, N shards with 3 replicas each, max_ts spread over 60 days,
a tombstone-gate mix, one old-data-estimate-only shard, one tie group (omit
with --no-tie), one shard with a stale replica version, one shard seen on 2
stores only.
"""
import json
import os
import random
import sys
import datetime as dt

UTC = dt.timezone.utc
MIB = 1024 * 1024


def tso(t):
    return int(t.timestamp() * 1000) << 18


def level(lv, max_ts, entries, tombs, old_entries, data_size, num_tables=3):
    return {"level": lv, "num-tables": num_tables, "data-size": data_size, "index-size": data_size // 50,
            "in-mem-index-size": 0, "filter-size": data_size // 100, "in-mem-filter-size": 0, "max-ts": max_ts,
            "entries": entries, "old-entries": old_entries, "tombs": tombs, "kv-size": data_size,
            "in-use-blob-size": 0, "columnar-size": 0}


def shard(sid, ver, active, kind, max_ts_l2, now):
    """kind: tomb (passes gate2) | old (gate3 estimate only) | none (mature, no gate)."""
    entries = 2_000_000
    if kind == "tomb":
        tombs, old = 900_000, 300_000
    elif kind == "old":
        tombs, old = 5_000, 1_200_000
    else:
        tombs, old = 5_000, 100_000
    l2 = level(2, max_ts_l2, entries // 4, tombs // 4, old // 4, 120 * MIB)
    l3 = level(3, max_ts_l2 - 1000, entries - entries // 4, tombs - tombs // 4, old - old // 4, 480 * MIB)
    # L1 is newer than L2+ and must not count toward lv2plus.
    l1 = level(1, tso(now), 50_000, 100, 10, 30 * MIB, 1)
    return {
        "id": sid, "ver": ver, "keyspace": 7, "start": "", "end": "", "inner-key-off": 4, "active": active,
        "compacting": False, "flushed": True, "mem-table-count": 1, "mem-table-size": 0,
        "l0-table-count": 1, "l0-table-size": 8 * MIB, "blob-table-count": 0,
        "cfs": [{"levels": [l1, l2, l3]}, {"levels": []}, {"levels": []}],
        "max-ts": tso(now), "entries": entries, "old-entries": old, "old-data-size": 0, "tombs": tombs,
        "kv-size": 600 * MIB, "total-size": 640 * MIB, "unconverted-l0-count": 0,
        "manual-major-compaction": False, "has-over-bound-data": False,
    }


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    out = args[0] if args else "fake-stats"
    n = int(args[1]) if len(args) > 1 else 300
    tie = "--no-tie" not in sys.argv   # --no-tie: no 15-shard tie group (plan exits 0)
    os.makedirs(out, exist_ok=True)
    random.seed(7)
    now = dt.datetime.now(UTC)
    stuck = now - dt.timedelta(days=59)
    stores = {1: [], 2: [], 3: []}
    kinds = ["tomb"] * 6 + ["none"] * 3 + ["old"]
    tie_ts = tso(now - dt.timedelta(days=30))
    for i in range(n):
        sid = 1000 + i
        age_days = random.lognormvariate(1.5, 1.2)
        age_days = min(age_days, 58.9)
        mts = tso(now - dt.timedelta(days=age_days))
        if tie and 20 <= i < 35:
            mts = tie_ts  # 15 shards share one max_ts -> tie group larger than step 10
        if i == 5:
            mts = tso(stuck - dt.timedelta(days=1))  # already released
        if i == 6:
            mts = tso(now - dt.timedelta(minutes=2))  # beyond the end target
        kind = "tomb" if tie and 20 <= i < 35 else random.choice(kinds)
        leader = random.choice([1, 2, 3])
        for st in stores:
            if i == 7 and st == 3:
                continue  # replica missing on store 3
            ver = 5 if not (i == 8 and st == 2) else 4  # stale replica version
            stores[st].append(shard(sid, ver, st == leader, kind, mts, now))
    for st, shards in stores.items():
        with open(os.path.join(out, "store-%d.json" % st), "w") as f:
            json.dump(shards, f)
        with open(os.path.join(out, "store-%d.metrics" % st), "w") as f:
            f.write('tikv_server_info{hash="2fe4088e9aac570e0615941a6e729e67e63f503e",version="v9.0.0"} 1\n')
            f.write('tikv_raftstore_keyspace_gc_safe_points{keyspace_name="SYSTEM"} %d\n' % tso(now))
            f.write('tikv_raftstore_keyspace_gc_safe_points{keyspace_name="10658480506726873193"} %d\n' % tso(stuck))
            f.write('tikv_raftstore_region_count{type="region"} %d\n' % len(shards))
    with open(os.path.join(out, "manifest.txt"), "w") as f:
        f.write("[x] keyspace_id=7 keyspace_name=10658480506726873193\n[x] collect end stores=3 failed=0\n")
    print("wrote %s: %d shards, stuck safe point %s" % (out, n, stuck.isoformat()))


if __name__ == "__main__":
    main()
