# CSE L3 Chaos Tests

## Quick Start

### Attach Mode (default — requires a running cluster)

```bash
# 1. Build TiKV
cd <repo> && make build

# 2. Start cluster (PD + TiKV + TiDB)
#    Use your preferred method, or the existing start script:
./run/start.sh

# 3. Check cluster is 2F1A-ready
make chaos-check

# 4. Run all chaos tests
make chaos-test
```

### Managed Mode (starts its own cluster)

```bash
# Build TiKV first
cd <repo> && make build

# Set required binary paths
export PD_BIN=/path/to/pd-server
export TIDB_BIN=/path/to/tidb-server
export MINIO_BIN=/path/to/minio
export MC_BIN=/path/to/mc

# Run managed chaos test
make chaos-test-managed
```

## Single Test Commands

```bash
# Check cluster health + 2F1A config
make chaos-check

# Run specific tests via the unified runner
./tests/chaos/run.sh check          # Verify cluster
./tests/chaos/run.sh degrade        # Kill/restart voter
./tests/chaos/run.sh cascade        # Cascade failure
./tests/chaos/run.sh cas [N]        # CAS safety (N elections, default 10)
./tests/chaos/run.sh workload       # Go chaos framework (attach mode)
./tests/chaos/run.sh managed        # Go chaos framework (managed mode)
./tests/chaos/run.sh all            # All of the above
```

## Managed vs Attach Mode

| Aspect | Attach | Managed |
|--------|--------|---------|
| Cluster lifecycle | External — you start/stop it | Automatic — managed by chaos-test |
| Required env vars | `PD_ADDR`, `TIDB_ADDR` | `PD_BIN`, `TIDB_BIN`, `MINIO_BIN`, `MC_BIN` |
| Best for | Iterative testing against a long-running cluster | CI/CD and automated test runs |
| Flags | `--attach` (default) | `--managed` |

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `PD_ADDR` | `http://127.0.0.1:2379` | PD endpoint |
| `TIDB_ADDR` | `127.0.0.1:4000` | TiDB address |
| `TIKV_BIN` | `<repo>/target/debug/tikv-server` | TiKV binary path |
| `CHAOS_COUNT` | `10` | CAS election iterations |
| `CHAOS_TIME` | `30s` | Workload test duration (managed) / `2m` (attach) |
| `CHAOS_WORKLOAD` | `counter` | Workload types (managed) / `counter,bank` (attach) |
| `CHAOS_NEMESIS` | `none` | Nemesis types (managed) / `kill` (attach) |
| `CHAOS_OUTPUT` | `report-managed.json` | Report output path (managed) / `report.json` (attach) |
| `CHAOS_CONCURRENCY` | `4` | Workload concurrency (managed) |
| `PD_BIN` | — | **Required for managed mode** — Path to pd-server |
| `TIDB_BIN` | — | **Required for managed mode** — Path to tidb-server |
| `MINIO_BIN` | — | **Required for managed mode** — Path to minio |
| `MC_BIN` | — | **Required for managed mode** — Path to mc (MinIO Client) |

## Prerequisites

## Prerequisites

- **Linux** (iptables/tc for partition tests; kill -9 for process injection)
- **Go 1.21+** (for chaos-test binary)
- **`jq`** (JSON query tool)
- **MySQL client** (`mysql` CLI for TiDB SQL workloads)
- **PD + TiDB binaries** (for cluster setup)

## Architecture

```
tests/chaos/
├── run.sh              # Unified entry point (this file)
├── main.go             # Go chaos framework (Counter/Bank + nemesis)
├── cluster.go          # PD API client + store management
├── workload.go         # Counter workload
├── workload_bank.go    # Bank workload
├── nemesis.go          # Nemesis interface + KillNemesis
├── checker.go          # Invariant checker + reporter
├── tikv_args.go        # TiKV argument helpers
├── go.mod / go.sum     # Go module
├── manual/
│   ├── lib.sh          # Common bash library (discovery, kill, restart)
│   ├── kill-voter.sh   # Kill follower, verify degradation
│   ├── restart-voter.sh# Restart voter, verify recovery
│   ├── cascade-failure.sh  # Cascade: kill both voters, verify safety
│   ├── cas-election.sh # CAS safety: repeated elections test
│   └── partition.sh    # Network partition (requires root)
```

## Portability

All paths are repo-relative. Override via environment variables for custom setups:
- `TIKV_BIN` — Point to a release build on another machine
- `PD_ADDR` + `TIDB_ADDR` — Point to cluster on another host