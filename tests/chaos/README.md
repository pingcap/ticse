# CSE L3 Chaos Tests

Chaos testing framework for 2F1A witness topology. Verifies that the
cluster handles kill, pause, partition, and cascade failures without
data loss or split brain.

## Quick Start

### Attach Mode (default — requires a running cluster)

```bash
# Terminal 1: Start cluster (blocks until Ctrl+C)
source tests/chaos/env.sh
bash tests/chaos/run.sh start-cluster

# Terminal 2: Run chaos test
bash tests/chaos/run.sh attach
```

Or a single command with custom settings:

```bash
bash tests/chaos/run.sh attach -- --nemesis cascade --workload bank --time-limit 5m
```

### Managed Mode (self-contained — starts and stops its own cluster)

```bash
source tests/chaos/env.sh
bash tests/chaos/run.sh managed
```

## Commands

```bash
bash tests/chaos/run.sh start-cluster   # Start MinIO + tiup playground, block until Ctrl+C
bash tests/chaos/run.sh check           # Verify cluster health + 2F1A witness config
bash tests/chaos/run.sh attach          # Run chaos-test against existing cluster
bash tests/chaos/run.sh managed         # One-shot: start cluster → chaos → stop
```

## Nemesis Types

| Flag | Description |
|------|-------------|
| `kill` | SIGKILL one TiKV, wait, restart. |
| `pause` | SIGSTOP one TiKV, wait, SIGCONT. Measures unavailability via write probe. |
| `partition` | Isolate TiKV↔TiKV traffic using net_cls cgroup + iptables. TiDB↔TiKV remains intact. |
| `cascade` | Kill voter A → wait 20s → kill voter B → verify unavailable → restart both. |
| `cascade-2` | Same as cascade but reverses kill order. |

## Workloads

| Flag | Description |
|------|-------------|
| `counter` | Increment a shared counter; verify total = sum of increments. |
| `bank` | Transfer money between accounts; verify total balance unchanged. |
| `set` | INSERT IGNORE records; verify no data loss. |

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `MINIO_BIN` | — | Path to minio (required) |
| `MC_BIN` | — | Path to mc MinIO Client (required) |
| `TIKV_BIN` | `<repo>/target/debug/tikv-server` | TiKV binary |
| `PD_ADDR` | `127.0.0.1:2379` | PD endpoint for attach mode |
| `CHAOS_TIME` | `2m` | Test duration |
| `CHAOS_WORKLOAD` | `bank` | Comma-separated workloads |
| `CHAOS_NEMESIS` | `kill` | Comma-separated nemesis |
| `CHAOS_KILL_TARGET` | `random` | Kill target: random, follower, leader |
| `CHAOS_CONCURRENCY` | `4` | Workers per workload |
| `CHAOS_OUTPUT` | `report.json` | Report output path |

## Architecture

```
tests/chaos/
├── run.sh              # Unified entry point
├── start-cluster.sh    # Start MinIO + tiup playground
├── env.sh              # Environment variables (source before use)
├── main.go             # CLI entry point
├── cluster.go          # PD API client + store management
├── managed_cluster.go  # Managed cluster lifecycle
├── nemesis.go          # Nemesis interface + implementations
├── workload.go         # Counter workload interface
├── workload_bank.go    # Bank workload (transfers)
├── workload_set.go     # SET workload (INSERT IGNORE)
├── checker.go          # Invariant checker + report generation
├── probe.go            # Write probe for availability measurement
├── retry.go            # Retry logic with transient error detection
├── tikv_args.go        # TiKV argument helpers
└── go.mod / go.sum     # Go module
```

## Prerequisites

- **Linux** (iptables/tc for partition tests; cgroup support)
- **Go 1.21+** (for chaos-test binary)
- **`mysql` CLI** (for TiDB SQL workloads)
- **MinIO** (S3 storage backend)
- **tiup** (cluster orchestration)