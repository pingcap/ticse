# Stress Test (Minimal)

This is a minimal blackbox stress test for kvengine crash recovery.

## Scope
- Blackbox crash loop (SIGKILL) + restart
- Oracle validation (RefStore + Pending)
- Phantom write scan (TiKV -> RefStore)
- Basic logs + simple report

Out of scope:
- Whitebox failpoints
- Ingest/flush/compaction/split/merge
- LSM/DFS structure validation

## Directory Layout
All paths are under `base_dir`:
- `cluster/`    TiKV data
- `refstore/`   Test oracle (RocksDB)
- `pending/`    In-flight markers
- `logs/`       control/worker logs
- `report/`     `test_report.txt`
- `tikv.log`    TiKV log

## How It Works
- Control process spawns worker subprocess.
- Sleep random interval between `min_blackbox_interval` and `max_blackbox_interval`.
- SIGKILL worker, restart cluster, validate.
Worker loop steps:
1. pending.set + flush
2. TiKV mutate
3. RefStore update + sync
4. pending.clear

## Config Parameters
- `duration` (secs)
- `threads`
- `key_range`
- `value_size`
- `min_blackbox_interval` / `max_blackbox_interval`
- `base_dir`
- `init_seed`
- `enable_blob`
- `local_file_gc_interval` / `local_file_gc_timeout`

## Run
**Always use the script (do not run cargo test directly):**
```bash
./scripts/stress-test
./scripts/stress-test --duration=30 --threads=1 --key_range=100
```

## Report
After completion, `report/test_report.txt` includes:
- runtime summary
- last validation stats
- reproduction command
