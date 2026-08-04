# Table Group Milestone-1 Benchmark Harness

This directory freezes and validates the TiUP nightly TPCC baseline used by the Table Group Milestone-1 work. It invokes the TiUP `bench` component (`tiup bench tpcc`), commonly described as TiUP benchmark TPCC. It is an experiment harness, not a product runtime component.

## SQL in CSE + Table Group Architecture

![SQL in CSE + Table Group architecture](diagram/table-group-m1-architecture.gif)

The candidate architecture removes the TiDB compute tier. A MySQL client
connects to TiProxy, and TiProxy connects over the MySQL protocol directly to
the embedded listener on a CSE store. The selected CSE process owns the
planner, executor, process-local transaction handle, Region leader cache,
Raft path, and kvengine access used by the statement.
The diagram models one logical CSE cluster containing N CSE instances; every
Table Group is placed on exactly three replicas across those instances.

Table Group changes the physical unit of placement and splitting:

| Logical object | Physical placement contract |
| --- | --- |
| Non-partitioned table without an explicit multi-fragment group | An implicit one-fragment Table Group; table rows and local secondary indexes occupy one protected Region. |
| Partitioned table | Each physical partition plus its local indexes is one fragment backed by one protected Region. |
| Explicit Table Group with several tables | The same routing value selects corresponding fragments, allowing related physical objects to be placed on the same leader CSE. |

The durable Table Group mirror blocks automatic and manual Region split/merge
paths. A connection-scoped `tidb_table_group_routing_value` selects the exact
fragment before a transaction starts. If every row and index key touched by the
transaction remains in that fragment, CSE can plan and execute against its
process-local catalog and storage caches, acquire one immutable Region/Shard
pin, and commit through apply-complete strict one-participant 1PC. Raft still
replicates the write to peers; "local" means the SQL/storage execution path no
longer performs a TiDB-to-TiKV or CSE-to-CSE execution RPC.

A truly cross-fragment transaction is not eligible for the local 1PC path. It
still benefits from physical-object co-location because a table partition and
its local indexes no longer fan out across many independently split Regions.
The pinned M1 benchmark profiles fail closed on an unexpected fragment instead
of hiding locality loss behind a remote fallback. The current branch validates
this contract for the fixed TPCC and Sysbench catalogs; it does not claim a
general unrestricted SQL surface.

The architecture source is rendered in the Lanshu dark-sketch grammar. The
[static SVG](diagram/table-group-m1-architecture.svg) is the lightweight
fallback, the [animated GIF](diagram/table-group-m1-architecture.gif) shows
request and replication flow, and the [2560x3160 PNG rendering](diagram/table-group-m1-architecture@2x.png)
is suitable for zoomed inspection. The main figure intentionally focuses on
the SQL/data path and omits the PD control-plane panel. The diagram remains editable through the
[Excalidraw source](diagram/table-group-m1-architecture.excalidraw); its
[declarative spec](diagram/table-group-m1-architecture.spec.json) and
[renderer](diagram/render_table_group_m1_diagram.py) preserve the geometry for
future topology changes.

## Web3 Q1/Q2 Locality Gate

The Web3 gate is currently an implemented, tested measuring instrument, not a
completed performance result. A successful `verify-contract` or
`verify-source` command proves only that the frozen inputs have not drifted.
It does **not** prove the requested 10x QPS result. Qualification still requires
the exact dataset and matched live evidence from both three-replica topologies.

The immutable contract is [`web3/manifest.json`](web3/manifest.json), its
50-column MySQL/TiDB schema is
[`web3/schema-contract.sql`](web3/schema-contract.sql), and the offline
validator is [`web3/web3_harness.py`](web3/web3_harness.py). The profile pins:

| Input | Frozen value |
| --- | --- |
| hbx-web3 source | commit `9fafe03124065d870afc4bb8fc5c7ca9577b0148` |
| Linux/amd64 binary | SHA-256 `97f8f96b48abde5948a13c2e662de11eeee659f26368d18b58c178d1d0fc1b57` |
| Dataset | bucket `pr20031-web3-copy-154343023214-20260802`, prefix `lake_export/web3_test_01/` |
| Dataset identity | 303 objects, 21,250,837,292 bytes, 100,000,000 rows |
| Client profile | MySQL through TiProxy, C16, seed `20260803`, platform 14, `LIMIT 100`, prepared statement per connection |
| Parameter profile | 200-entry embedded pool and deterministic 4,096-entry cycle per query |
| Timing | 20 warm-up queries per worker, then 600 seconds per query, 120-second query timeout |
| Query execution | Q1 and Q2 are separate authoritative runs; flex is required additional evidence |
| Result semantics | prepared parameters and `SELECT *`; complete ordered rows, types, NULLs, collation, and errors compared |
| Baseline | one PD, one TiProxy, three TiDB, three TiKV, three replicas |
| Candidate | one PD, one TiProxy, three CSE, no TiDB/TiKV, three replicas |

### Verify the contract, source, and binary

Use Go `1.26.2`. Untracked historical hbx-web3 results are allowed, but any
tracked source modification fails verification. Build arguments and the
resulting binary bytes are part of the contract:

```bash
export CSE_ROOT=/mnt/nvme/src/table-group-m1-cloud-storage-engine
export WEB3_SOURCE=/mnt/nvme/src/hbx-web3
export WEB3_BINARY=/mnt/nvme/table-group-m1-web3/source/web3lake-linux-amd64
export WEB3_RUN=/mnt/nvme/table-group-m1-web3/runs/<new-run-id>
export WEB3_HARNESS="$CSE_ROOT/scripts/table-group-m1/web3/web3_harness.py"
export WEB3_CONTRACT="$CSE_ROOT/scripts/table-group-m1/web3/manifest.json"

python3 "$WEB3_HARNESS" --contract "$WEB3_CONTRACT" verify-contract

cd "$WEB3_SOURCE"
test "$(git rev-parse HEAD)" = 9fafe03124065d870afc4bb8fc5c7ca9577b0148
test -z "$(git status --porcelain --untracked-files=no)"
test "$(go version | awk '{print $3}')" = go1.26.2
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 \
  go build -trimpath -buildvcs=false -ldflags=-buildid= \
  -o "$WEB3_BINARY" ./cmd/web3lake

install -d -m 700 "$WEB3_RUN/safe"
python3 "$WEB3_HARNESS" --contract "$WEB3_CONTRACT" verify-source \
  --source-root "$WEB3_SOURCE" \
  --binary "$WEB3_BINARY" \
  --output "$WEB3_RUN/safe/source-verification.json"
```

Every output path must be new. The harness publishes canonical JSON
exclusively and refuses to replace an existing file or symlink.

### Verify the dataset listing before import

AWS credentials remain outside this repository and outside command metadata.
Use a short-lived, prefix-scoped read identity. Keep raw output and stderr in a
mode-0700 protected run directory; do not print or check in AWS errors because
they can contain credential material.

```bash
umask 077
install -d -m 700 "$WEB3_RUN/raw" "$WEB3_RUN/safe"

aws s3api list-objects-v2 \
  --bucket pr20031-web3-copy-154343023214-20260802 \
  --prefix lake_export/web3_test_01/ \
  --no-cli-pager --output json \
  >"$WEB3_RUN/raw/s3-listing.json" \
  2>"$WEB3_RUN/raw/s3-listing.stderr"

python3 "$WEB3_HARNESS" --contract "$WEB3_CONTRACT" dataset-manifest \
  --input "$WEB3_RUN/raw/s3-listing.json" \
  --output "$WEB3_RUN/safe/dataset-manifest.json"
```

Import must not start unless the sanitizer accepts an explicit
`IsTruncated=false`, exactly 303 unique traversal-safe keys, the exact total
bytes, bounded integrity identities, and no credential-shaped fields. Bind the
resulting `manifest_sha256` to every import, correctness, and measurement
artifact.

### Qualify matched live evidence

Collect Q1, Q2, and flex independently for each topology. Every run must carry
the contract/dataset/schema identities, exact profile, QPS and latency
percentiles, rows/errors, required locality counters, pre/post store and peer
health, one CPU profile per SQL process, RSS samples, and zero reconnects.
Correctness evidence must carry the exact parameter-stream hash, equal
baseline/candidate ordered-row hashes, and one match for every iteration.
The `raw_evidence_sha256` field in every run and correctness artifact must be
the lowercase SHA-256 of that artifact's complete protected raw evidence; a
shared summary hash or a hash reconstructed from selected fields is rejected.

```bash
python3 "$WEB3_HARNESS" --contract "$WEB3_CONTRACT" qualify \
  --baseline-q1 "$WEB3_RUN/safe/baseline-q1.json" \
  --baseline-q2 "$WEB3_RUN/safe/baseline-q2.json" \
  --baseline-flex "$WEB3_RUN/safe/baseline-flex.json" \
  --candidate-q1 "$WEB3_RUN/safe/candidate-q1.json" \
  --candidate-q2 "$WEB3_RUN/safe/candidate-q2.json" \
  --candidate-flex "$WEB3_RUN/safe/candidate-flex.json" \
  --correctness-q1 "$WEB3_RUN/safe/correctness-q1.json" \
  --correctness-q2 "$WEB3_RUN/safe/correctness-q2.json" \
  --correctness-flex "$WEB3_RUN/safe/correctness-flex.json" \
  --output "$WEB3_RUN/safe/qualification.json"
```

The validator ignores supplied pass flags and ratios. It recomputes every
comparison and passes only when Q1 and Q2 each reach at least 10x baseline QPS,
neither primary P99 regresses, ordered correctness is exact, candidate remote
row-lookup RPCs and execution fallbacks are zero, and all evidence/health gates
pass. Current CSE support for this general schema and SQL shape remains a
capability gap assigned to the parser/optimizer/executor units; no alternate
projection, rewritten query, or direct single-store result can satisfy this
gate.

## Step-by-Step Three-Store Deployment

This procedure deploys the tested candidate topology: one PD, three CSE stores,
one TiProxy, three replicas, and no TiDB. The `i4i-test-*` aliases and paths
below reproduce the measured environment. Replace the private addresses and
paths together when deploying elsewhere; do not mix a retained PD directory
with newly generated CSE data directories.

| Host | Role | Private address |
| --- | --- | --- |
| `i4i-test-1` | CSE store 1 | `172.31.37.44` |
| `i4i-test-2` | CSE store 2 | `172.31.40.73` |
| `i4i-test-3` | CSE store 3 | `172.31.35.208` |
| `i4i-test-4` | PD, TiProxy, workload and evidence | `172.31.36.41` |

The security group must allow self-ingress for PD `2379/2380`, CSE SQL `4000`,
Raft/client `20160`, and CSE status `20180`. Keep these ports private. Each
store needs its NVMe directory mounted at `/mnt/nvme`, a `nofile` limit of at
least 1,048,576, and synchronized clocks.

### 1. Check out and build the branch

Run Cargo commands serially on the build host:

```bash
ssh i4i-test-4
cd /mnt/nvme/src/table-group-m1-cloud-storage-engine
git fetch origin codex/table-group-m1
git switch codex/table-group-m1
git pull --ff-only origin codex/table-group-m1

make format
make clippy
make release
```

Record `git rev-parse HEAD` and SHA-256 for `target/release/tikv-server` and
`target/release/cse-ctl`. Copy the same `tikv-server` bytes to all three CSE
hosts and `cse-ctl` to the control host. Stage one pinned PD and TiProxy binary
on `i4i-test-4`; the benchmark result JSON records the accepted binary hashes.

### 2. Create the runtime layout and per-store configuration

Use one experiment root on every host. The retained measured deployment uses:

```bash
export CANDIDATE_ROOT=/mnt/nvme/table-group-m1-sysbench/formal-ad0fca3b-clean1
mkdir -p "$CANDIDATE_ROOT"/{bin,config,logs,run,runtime}
```

Choose one catalog profile per fresh PD/data set; TPCC and Sysbench catalogs
cannot share a Table Group authority:

| Profile | Retained root | Keyspace | Table Group | Fragments |
| --- | --- | ---: | ---: | ---: |
| TPCC | `/mnt/nvme/table-group-m1-compare/candidate` | 7 | 60000007 | 9 |
| Sysbench | `/mnt/nvme/table-group-m1-sysbench/formal-ad0fca3b-clean1` | 1 | 600000001 | 32 |

Start each CSE config from `etc/config-template.toml`, then set the following
M1-critical fields. Each store requires its own advertised addresses, data/WAL
paths, and bootstrap `embedded-sql.region-id`; the measured 32-fragment layout
used Region IDs `20`, `24`, and `28` for the three startup identities.

```toml
[storage]
api-version = 2
enable-ttl = true

[storage.local-transaction]
enabled = true
max-concurrent-transactions = 32
timestamp-lease-windows = 256
timestamp-lease-count = 262142
max-mutations = 4096
max-mutation-bytes = "16MiB"
max-key-size = "8KiB"
max-value-size = "4MiB"
max-scan-keys = 4096
max-scan-bytes = "16MiB"

[raftstore]
sync-log = true
hibernate-regions = false
pd-heartbeat-tick-interval = "1s"

[raftstore.table-group]
enabled = true
refresh-interval = "1s"
capacity-sampling-enabled = true
capacity-sample-max-age = "2s"
minimum-recovery-throughput = "16MiB"

[embedded-sql]
enabled = true
listen-address = "0.0.0.0:4000"
allow-empty-password = true
max-connections = 33
runtime-worker-threads = 8

[embedded-sql.tpcc]
enabled = true

[embedded-sql.sysbench]
enabled = false
```

Enable exactly one catalog profile for a dataset. Sysbench requires
`embedded-sql.sysbench.enabled = true`, TPCC disabled, 512 prepared statements,
and the same local-transaction limits. Set `[pd].endpoints` to
`http://172.31.36.41:2379`; set `[server]` and `[embedded-sql]` advertised
addresses to the current store. Configure the durable DFS backend or the
explicit experiment-local fallback before startup; never put access keys in
the repository.

Configure PD for three replicas and configure TiProxy to listen on `:6000` and
route directly to the Table Group backend:

```toml
[[proxy.backend-clusters]]
name = "table-group-m1"
pd-addrs = "127.0.0.1:2379"
table-group-keyspace-id = <KEYSPACE_ID>
table-group-id = <TABLE_GROUP_ID>
```

### 3. Bootstrap a fresh keyspace and Table Group

Start PD, then start all three CSE processes concurrently with embedded SQL
temporarily disabled. Wait until PD reports exactly three `Up` stores. Create
the transactional keyspace and selected-fragment, three-replica Table Group
from the control host:

```bash
export CANDIDATE_ROOT=/mnt/nvme/table-group-m1-sysbench/fresh
export PD_UNIT=tg-m1-candidate-pd
export CSE_UNIT=tg-m1-candidate-cse
export TIPROXY_UNIT=tg-m1-candidate-tiproxy

ssh i4i-test-4 "sudo systemctl stop ${PD_UNIT}.service 2>/dev/null || true;
  sudo systemd-run --unit=${PD_UNIT} \
    --property=User=ec2-user --property=Group=ec2-user \
    --property=LimitNOFILE=1048576 \
    --property=WorkingDirectory=${CANDIDATE_ROOT} \
    --property=StandardOutput=append:${CANDIDATE_ROOT}/logs/pd.stdout \
    --property=StandardError=append:${CANDIDATE_ROOT}/logs/pd.stdout \
    ${CANDIDATE_ROOT}/bin/pd-server \
      --name=pd-table-group-m1 \
      --data-dir=${CANDIDATE_ROOT}/runtime/pd-data \
      --client-urls=http://0.0.0.0:2379 \
      --advertise-client-urls=http://172.31.36.41:2379 \
      --peer-urls=http://0.0.0.0:2380 \
      --advertise-peer-urls=http://172.31.36.41:2380 \
      --initial-cluster=pd-table-group-m1=http://172.31.36.41:2380 \
      --config=${CANDIDATE_ROOT}/config/pd.toml"

# cse.bootstrap.toml is the per-host config from step 2 with embedded SQL off.
pids=()
for host in i4i-test-1 i4i-test-2 i4i-test-3; do
  ssh "$host" "sudo systemctl stop ${CSE_UNIT}.service 2>/dev/null || true;
    sudo systemd-run --unit=${CSE_UNIT} \
      --property=User=ec2-user --property=Group=ec2-user \
      --property=LimitNOFILE=1048576 \
      --property=WorkingDirectory=${CANDIDATE_ROOT} \
      --property=StandardOutput=append:${CANDIDATE_ROOT}/logs/cse.stdout \
      --property=StandardError=append:${CANDIDATE_ROOT}/logs/cse.stdout \
      --setenv=TG_M1_PROTOTYPE_LOCAL_LOCK_OWNERSHIP=1 \
      ${CANDIDATE_ROOT}/bin/tikv-server \
        --config=${CANDIDATE_ROOT}/config/cse.bootstrap.toml" &
  pids+=("$!")
done
for pid in "${pids[@]}"; do wait "$pid"; done
```

The environment switch above reproduces the measured prototype lock-ownership
condition; it is not a claim that uncoordinated external readers, writers, or
leader movement are production-safe. Once PD health and all three stores are
`Up`, create the authority:

```bash
PD_URL=http://127.0.0.1:2379
KEYSPACE_ID=1                 # Use 7 for the retained TPCC identity.
KEYSPACE_NAME=table-group-m1-sysbench
TABLE_GROUP_ID=600000001     # Use 60000007 for TPCC.
PARTITIONS=32                # Use 9 for TPCC.

jq -nc --argjson id "$KEYSPACE_ID" --arg name "$KEYSPACE_NAME" \
  '{id:$id,name:$name,config:{region_bound_type:"txn"}}' \
  | curl -fsS -X POST -H 'Content-Type: application/json' \
      --data-binary @- "$PD_URL/pd/api/v2/keyspaces/id"

TOKEN=$(openssl rand -hex 32)
"$CANDIDATE_ROOT/bin/cse-ctl" table-group create \
  --pd "$PD_URL" \
  --keyspace-id "$KEYSPACE_ID" \
  --requested-table-group-id "$TABLE_GROUP_ID" \
  --partitions "$PARTITIONS" \
  --replicas 3 \
  --operation-token-hex "$TOKEN" \
  > "$CANDIDATE_ROOT/run/table-group-create.json"

jq -e --argjson keyspace "$KEYSPACE_ID" \
      --argjson group "$TABLE_GROUP_ID" \
      --argjson partitions "$PARTITIONS" \
  '.identity.keyspace_id == $keyspace and
   .identity.table_group_id == $group and
   (.fragments | length) == $partitions' \
  "$CANDIDATE_ROOT/run/table-group-create.json"
```

Use the returned fragment-to-Region bindings to assign one local startup
Region to each store, enable the selected embedded SQL profile, and restart all
three CSE processes concurrently. Wait for every fragment Region to have three
peers and one leader, then start TiProxy. Starting TiProxy before the complete
Table Group authority and CSE listeners are ready is invalid.

```bash
# Replace cse.bootstrap.toml with the active per-host cse.toml from step 2.
pids=()
for host in i4i-test-1 i4i-test-2 i4i-test-3; do
  ssh "$host" "sudo systemctl stop ${CSE_UNIT}.service;
    sudo systemd-run --unit=${CSE_UNIT} \
      --property=User=ec2-user --property=Group=ec2-user \
      --property=LimitNOFILE=1048576 \
      --property=WorkingDirectory=${CANDIDATE_ROOT} \
      --property=StandardOutput=append:${CANDIDATE_ROOT}/logs/cse.stdout \
      --property=StandardError=append:${CANDIDATE_ROOT}/logs/cse.stdout \
      --setenv=TG_M1_PROTOTYPE_LOCAL_LOCK_OWNERSHIP=1 \
      ${CANDIDATE_ROOT}/bin/tikv-server \
        --config=${CANDIDATE_ROOT}/config/cse.toml" &
  pids+=("$!")
done
for pid in "${pids[@]}"; do wait "$pid"; done

ssh i4i-test-4 "sudo systemctl stop ${TIPROXY_UNIT}.service 2>/dev/null || true;
  sudo systemd-run --unit=${TIPROXY_UNIT} \
    --property=User=ec2-user --property=Group=ec2-user \
    --property=LimitNOFILE=1048576 \
    --property=WorkingDirectory=${CANDIDATE_ROOT} \
    --property=StandardOutput=append:${CANDIDATE_ROOT}/logs/tiproxy.stdout \
    --property=StandardError=append:${CANDIDATE_ROOT}/logs/tiproxy.stdout \
    ${CANDIDATE_ROOT}/bin/tiproxy \
      --config=${CANDIDATE_ROOT}/config/tiproxy.toml"
```

### 4. Restore the retained measured deployment

When the measured PD/CSE directories and canonical leader-layout artifact are
still present, the checked-in scripts perform the ordered stop, PD recovery,
concurrent CSE recovery, leader restoration, health gates, and TiProxy start:

```bash
export CONTROL_HOST=i4i-test-4
export CANDIDATE_ROOT=/mnt/nvme/table-group-m1-sysbench/formal-ad0fca3b-clean1

scripts/table-group-m1/sysbench/activate_candidate_cluster.sh
```

This is a restore path, not a blank-machine installer. It intentionally reuses
the retained PD authority, CSE data, configs, and leader-layout JSON. Use the
fresh bootstrap in the previous step when any of those identities change. The
retained TPCC root has a different 9-fragment authority and follows the manual
startup and catalog-recovery procedure in the matched TPCC section below.

### 5. Verify admission before loading data

Do not admit a workload until all commands below succeed:

```bash
ssh i4i-test-4 \
  'curl -fsS http://127.0.0.1:2379/pd/api/v1/stores |
   jq -e "(.count == 3) and
          ([.stores[].store.state_name] | all(. == \"Up\"))"'

ssh i4i-test-4 \
  'curl -fsS http://127.0.0.1:3080/api/debug/health >/dev/null &&
   ss -lnt | grep -q ":6000 "'

ssh i4i-test-4 \
  "$CANDIDATE_ROOT/bin/cse-ctl table-group show \
     --pd http://127.0.0.1:2379 \
     --keyspace-id 1 --table-group-id 600000001"
```

Also require zero missing/down/pending peers, zero pending operators, the exact
fragment count, and the intended leader distribution. A `Disconnected` store
during the restart window is expected; a non-`Up` store at workload admission
is a hard failure.

### 6. Prepare and verify TPCC

The candidate catalog is process-local after publication, so the first fresh
catalog creation is followed by the documented restart sequence. Keep every
go-tpc invocation at the selected thread count and preserve its SQL and
transaction boundaries:

```bash
GO_TPC=/mnt/nvme/src/table-group-m1-go-tpc/bin/go-tpc-session-route-32

"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 32 tpcc --warehouses 100 --table-group-partitions 9 prepare

# Restart all three CSE processes after catalog publication. If the first
# prepare stopped after database creation, run DDL-only, restart, then load.
"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 32 tpcc --warehouses 100 --table-group-partitions 9 \
  prepare --table-group-ddl-only

"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 32 tpcc --warehouses 100 --table-group-partitions 9 prepare

"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 32 tpcc --warehouses 100 --table-group-partitions 9 check
```

### 7. Run the benchmark and retain evidence

Run pre-check, warm-up, measurement, and post-check in that order. The matched
three-store TPCC commands are listed under
[Measurement and validation procedure](#measurement-and-validation-procedure).
For the 32-table x 10-million-row Sysbench matrix, materialize the pinned Lua
harness and run the candidate scripts under
[Distributed Sysbench Matrix](#distributed-sysbench-matrix). Every accepted
run retains commands, hashes, store/peer state, raw output, three CPU profiles,
TPS/tpmC, P99, ignored errors, reconnects, and final Table Group inspection.

## Restored Single-Store TPCC Result

The formal Gate U7 result is the original single-store performance ceiling:
one PD, one CSE, no TiDB, no TiProxy, one replica, 100 warehouses, and exactly
16 clients. CSE sustained **90,826.7 tpmC** versus **24,949.1 tpmC** from the
frozen one-PD/one-TiDB/one-TiKV nightly baseline, or **3.640x throughput
(+264.0%)**.

| Metric | Nightly baseline | Direct CSE | Latency improvement |
| --- | ---: | ---: | ---: |
| Measurement tpmC | 24,949.1 | **90,826.7** | **3.640x throughput** |
| Delivery P99 | 100.7 ms | **27.3 ms** | **3.689x lower / 72.89% less** |
| New Order P99 | 37.7 ms | **8.9 ms** | **4.236x lower / 76.39% less** |
| Order Status P99 | 25.2 ms | **4.2 ms** | **6.000x lower / 83.33% less** |
| Payment P99 | 28.3 ms | **5.8 ms** | **4.879x lower / 79.51% less** |
| Stock Level P99 | 32.5 ms | **9.4 ms** | **3.457x lower / 71.08% less** |

The geometric mean of the five P99 improvement ratios is **4.363x lower**.
Both sides used 100 warehouses, 16 clients, one storage node, and one replica,
but they did not use matched durations: the frozen baseline used a 600-second
warm-up and 1,800-second measurement, while Gate U7 used 60 and 300 seconds.
Keep this result separate from the matched three-store comparison below.

The candidate passed all four consistency phases, recorded zero workload
errors, recovered the same catalog after restart, and validated zero 2PC,
internal execution RPC, split, lease refill, OOM, or ownership drift. Exact
source pins, binary hashes, run IDs, and sealed evidence hashes are in
[`results/gate-u7-formal-07fa82e007-a.json`](results/gate-u7-formal-07fa82e007-a.json).

## Matched 32-Thread Three-Store Comparison

On 2026-08-01, Table Group M1 sustained **102,742.3 tpmC**, compared with
**41,011.5 tpmC** from the classic TiDB/TiKV baseline. The result is an epic
architecture optimization milestone: **2.505x throughput (+150.52%)** while
removing all three TiDB servers from the candidate topology.

| Metric | Classic baseline | Table Group M1 | Improvement |
| --- | ---: | ---: | ---: |
| Measurement tpmC | 41,011.5 | **102,742.3** | **2.505x** |
| Warm-up tpmC | 41,288.8 | **103,762.1** | 2.513x |
| New Order P99 | 37.7 ms | **16.8 ms** | **2.244x lower / 55.44% less** |
| Delivery P99 | 121.6 ms | **46.1 ms** | **2.638x lower / 62.09% less** |
| Payment P99 | 30.4 ms | **9.4 ms** | **3.234x lower / 69.08% less** |
| Order Status P99 | 19.9 ms | **5.2 ms** | **3.827x lower / 73.87% less** |
| Stock Level P99 | 23.1 ms | **10.5 ms** | **2.200x lower / 54.55% less** |

The geometric mean of the five P99 improvement ratios is **2.763x lower**.

The comparison fixed all workload-side variables that affect concurrency and
scale:

- 100 warehouses and 32 client threads
- one TiProxy SQL entry point on `i4i-test-4:6000`
- 60-second warm-up followed by a 120-second measurement
- the same go-tpc binary, SHA-256
  `0060056018fcfd892c55e6f734f2b43d9431b93d4e0a6a690082aedbab4ae04a`
- three i4i.2xlarge storage hosts, three replicas, and private VPC traffic
- unchanged TPCC SQL count, order, parameters, and transaction boundaries;
  single-row updates were not converted to batch updates

The datasets were prepared independently using the same TPCC scale and schema.
This run is a controlled short comparison, not a final 300-second warm-up plus
600-second measurement qualification result.

### Topologies and deployed identities

| Host | Classic baseline | Table Group M1 |
| --- | --- | --- |
| `i4i-test-1` | TiDB 1 + TiKV 1 | CSE store 1 |
| `i4i-test-2` | TiDB 2 + TiKV 2 | CSE store 2 |
| `i4i-test-3` | TiDB 3 + TiKV 3 | CSE store 3 |
| `i4i-test-4` | PD + TiProxy + go-tpc | PD + TiProxy + go-tpc |

The baseline used TiDB commit `23bff313186b8ceb61fcbe9faac43ae700e7fb14`,
TiKV commit `d291ecdf4cc579daca4d6726a66662234856aeb5`, and PD commit
`e61f727708f63997c0ee555fc7c462a6ac82f8db`. The candidate CSE binary reports
source HEAD `37287bf66a0e95dc07f30eddce2c68219f2ee233` and has SHA-256
`a2163454220315a4231e4ba6ce3dc54415f18be9f8fabea51aba315886c7330d`.
The candidate Table Group is keyspace 7, group 60000007, with nine hash
fragments and three replicas. Exact hashes for all compared binaries are in
[`results/tpcc-3store-32threads-20260801.json`](results/tpcc-3store-32threads-20260801.json).

### Deployment and preparation procedure

The checked-in baseline inventory is
[`config/compare-baseline-3store.yaml`](config/compare-baseline-3store.yaml).
It fixes one PD, three TiKV stores, three TiDB servers, replication factor
three, and the private host addresses. Start components in dependency order:
PD, three TiKV stores, three TiDB servers, then TiProxy. Reject the deployment
until all three stores are `Up`, every service listener is present, and PD
reports zero missing, down, and pending peers.

For the candidate, start its PD first, then start CSE on `i4i-test-1` through
`i4i-test-3` using each host's persisted
`/mnt/nvme/table-group-m1-compare/candidate/config/cse-active.toml` and these
environment variables:

```bash
TG_M1_PROTOTYPE_LOCAL_LOCK_OWNERSHIP=1
RUST_BACKTRACE=1
```

Wait for three `Up` stores and all nine fragment leaders before starting
TiProxy with
`/mnt/nvme/table-group-m1-compare/candidate/config/tiproxy.toml`. Its backend
identity must match keyspace 7 and Table Group 60000007. After creating the
Table Group catalog, restart all three CSE processes so each process-local
catalog recovers the same metadata, load the rows, and restart once more before
the checked run. The preparation commands use the same 32-thread go-tpc binary:

```bash
GO_TPC=/mnt/nvme/src/table-group-m1-go-tpc/bin/go-tpc-session-route-32

# Classic baseline, through its TiProxy.
"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc_baseline \
  --threads 32 tpcc --warehouses 100 prepare

# Table Group catalog and rows, through the candidate TiProxy.
"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 32 tpcc --warehouses 100 --table-group-partitions 9 prepare
```

The candidate's first catalog creation may intentionally stop before row load;
when that happens, restart CSE, run `prepare --table-group-ddl-only`, restart
CSE again, and run the full `prepare`. This preserves the catalog recovery
invariant and does not change TPCC workload semantics.

### Measurement and validation procedure

Run the standard check immediately before the warm-up, then use these exact
warm-up and measurement commands. Run the same standard check again afterward.
For the candidate commands, append `--table-group-partitions 9` after
`--warehouses 100`; the baseline commands omit only that routing option and use
database `tpcc_baseline`.

```bash
"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 32 tpcc --warehouses 100 --table-group-partitions 9 check

"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 32 --time 60s tpcc --warehouses 100 \
  --table-group-partitions 9 run

"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 32 --time 120s tpcc --warehouses 100 \
  --table-group-partitions 9 run

"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 32 tpcc --warehouses 100 --table-group-partitions 9 check
```

Capture store state and the PD missing/down/pending-peer endpoints before and
after measurement. Also retain TiProxy metrics, component logs, exit status,
the 32 worker-drain messages, workload error scan, commands, and binary hashes.
Both sides passed 1,100/1,100 pre-run and post-run checks, drained 32/32
workers, returned zero from every workload phase, emitted zero workload errors,
and ended with zero missing, down, or pending peers.

The immutable remote evidence is retained at:

- Candidate:
  `/mnt/nvme/table-group-m1-compare/candidate/evidence/profile/session-route-32threads-20260801T145024Z`
- Baseline:
  `/mnt/nvme/table-group-m1-compare/baseline/evidence/tpcc-32threads-20260801T145911Z`

## Supplemental 16-Thread Three-Store Result

The same 100-warehouse candidate topology sustained **61,118.6 tpmC** at 16
threads after a **62,463.7 tpmC** warm-up. New Order P99 was 15.2 ms. All 16
workers drained, the workload emitted no errors, and PD ended with zero missing,
down, or pending peers. This result is supplemental because no matched
16-thread nightly baseline was run; it is not used to calculate the 2.505x
comparison above. Its measured P99 values are reported below, but a latency
improvement ratio is intentionally not claimed without a matched baseline.

| Metric | Table Group M1 |
| --- | ---: |
| Measurement tpmC | **61,118.6** |
| Warm-up tpmC | 62,463.7 |
| Delivery P99 | 32.5 ms |
| New Order P99 | 15.2 ms |
| Order Status P99 | 4.7 ms |
| Payment P99 | 7.3 ms |
| Stock Level P99 | 9.4 ms |

The machine-readable result is
[`results/tpcc-3store-16threads-20260801.json`](results/tpcc-3store-16threads-20260801.json),
and immutable remote evidence is retained at
`/mnt/nvme/table-group-m1-compare/candidate/evidence/profile/session-route-cse-profile-16threads-20260801T142518Z`.

## Distributed Sysbench Matrix

The Sysbench comparison uses the TiUP playground nightly component set as its
baseline, expanded to the fixed distributed topology below. It is not a
single-TiDB baseline.

| Host | Nightly baseline | Table Group M1 |
| --- | --- | --- |
| `i4i-test-1` | TiDB 1 + TiKV 1 | CSE 1 |
| `i4i-test-2` | TiDB 2 + TiKV 2 | CSE 2 |
| `i4i-test-3` | TiDB 3 + TiKV 3 | CSE 3 |
| `i4i-test-4` | PD + TiProxy + Sysbench | PD + TiProxy + Sysbench |

Both sides use three replicas and the same four i4i.2xlarge machines, private
VPC network, TiProxy SQL entry point, patched Sysbench 1.0.20 binary, generated
Lua inventory, random seed, and scenario definitions. The baseline has exactly three
TiDB and three TiKV processes. The candidate has exactly three CSE processes
and no TiDB process.

The populated dataset contains 32 tables with 10,000,000 rows per table and
one secondary index. Each candidate table and its secondary index remain in
one unsplittable Table Group fragment. The nightly TiKV baseline retains its
normal multi-Region layout; its primary-key and secondary-index ranges are
pre-split into eight Regions each before loading so a 32-thread prepare cannot
race dynamic Region splits. Pre-split time is included in the reported
baseline prepare time.

Every populated workload runs at exactly 16 and 32 threads, with a 300-second
warm-up followed by a 600-second measurement:

```text
oltp_read_write.lua       oltp_read_only.lua
oltp_write_only.lua       oltp_point_select.lua
select_random_points.lua  select_random_ranges.lua
oltp_insert.lua           oltp_update_index.lua
oltp_update_non_index.lua
```

`bulk_insert.lua` is run separately for each topology and thread count against
an isolated empty 32-table database. The compared topologies use identical
transaction boundaries, SQL order, parameters, and single-row UPDATE
statements; single-row updates are never converted to batch updates.

### Measured results

Table Group M1 won all **20 of 20** matched throughput comparisons. The
geometric-mean speedup is **2.624x**, with individual results ranging from
**1.845x** to **4.021x**. Every accepted run completed the full 300-second
warm-up and 600-second measurement with zero fatal workload lines, ignored
errors, or reconnects, retained three non-empty CPU profiles, and ended with
all three stores `Up`.

The **18 rows with a measurable non-zero P99 all improved latency**. Their P99
improvement is **2.831x lower by geometric mean**, ranging from **1.843x** to
**4.538x lower**. The table reports both the ratio and the percentage reduction
so throughput and tail latency can be evaluated independently.

| Workload | Threads | Nightly TPS | M1 TPS | TPS speedup | Nightly P99 | M1 P99 | P99 improvement |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `oltp_read_write.lua` | 16 | 764.82 | **1,837.17** | **2.402x** | 28.67 ms | **11.45 ms** | **2.504x / 60.06% less** |
| `oltp_read_write.lua` | 32 | 991.84 | **3,122.42** | **3.148x** | 49.21 ms | **13.95 ms** | **3.528x / 71.65% less** |
| `oltp_read_only.lua` | 16 | 1,205.83 | **2,586.04** | **2.145x** | 18.61 ms | **8.13 ms** | **2.289x / 56.31% less** |
| `oltp_read_only.lua` | 32 | 1,704.44 | **4,456.11** | **2.614x** | 27.66 ms | **9.56 ms** | **2.893x / 65.44% less** |
| `oltp_write_only.lua` | 16 | 2,394.87 | **6,374.75** | **2.662x** | 10.84 ms | **3.30 ms** | **3.285x / 69.56% less** |
| `oltp_write_only.lua` | 32 | 3,159.93 | **10,729.15** | **3.395x** | 18.28 ms | **4.49 ms** | **4.071x / 75.44% less** |
| `oltp_point_select.lua` | 16 | 22,532.20 | **49,567.21** | **2.200x** | 0.94 ms | **0.51 ms** | **1.843x / 45.74% less** |
| `oltp_point_select.lua` | 32 | 41,533.02 | **87,687.98** | **2.111x** | 1.18 ms | **0.61 ms** | **1.934x / 48.31% less** |
| `select_random_points.lua` | 16 | 9,353.30 | **17,402.01** | **1.861x** | 3.13 ms | **1.42 ms** | **2.204x / 54.63% less** |
| `select_random_points.lua` | 32 | 13,593.55 | **27,911.71** | **2.053x** | 4.91 ms | **1.79 ms** | **2.743x / 63.54% less** |
| `select_random_ranges.lua` | 16 | 10,095.54 | **18,626.39** | **1.845x** | 2.30 ms | **1.23 ms** | **1.870x / 46.52% less** |
| `select_random_ranges.lua` | 32 | 14,670.99 | **31,403.42** | **2.141x** | 4.03 ms | **1.50 ms** | **2.687x / 62.78% less** |
| `oltp_insert.lua` | 16 | 5,909.70 | **18,201.92** | **3.080x** | 4.25 ms | **1.14 ms** | **3.728x / 73.18% less** |
| `oltp_insert.lua` | 32 | 7,943.36 | **29,688.42** | **3.738x** | 7.17 ms | **1.58 ms** | **4.538x / 77.96% less** |
| `oltp_update_index.lua` | 16 | 4,897.50 | **16,260.09** | **3.320x** | 5.09 ms | **1.39 ms** | **3.662x / 72.69% less** |
| `oltp_update_index.lua` | 32 | 6,063.39 | **24,380.85** | **4.021x** | 9.73 ms | **2.39 ms** | **4.071x / 75.44% less** |
| `oltp_update_non_index.lua` | 16 | 7,366.31 | **18,489.26** | **2.510x** | 3.02 ms | **1.18 ms** | **2.559x / 60.93% less** |
| `oltp_update_non_index.lua` | 32 | 11,848.85 | **30,316.70** | **2.559x** | 4.25 ms | **1.70 ms** | **2.500x / 60.00% less** |
| `bulk_insert.lua` | 16 | 105,491.26 | **286,596.99** | **2.717x** | 0.00 ms | 0.00 ms | n/a: both round to 0.00 ms |
| `bulk_insert.lua` | 32 | 91,371.25 | **303,624.26** | **3.323x** | 0.00 ms | 0.00 ms | n/a: both round to 0.00 ms |

`bulk_insert.lua` reports one batched event as many transactions, so its
Sysbench percentile histogram rounds P99 to 0.00 ms; TPS is the meaningful
comparison for those two rows. The machine-readable report, including the
selected summary path for every row, is
[`results/sysbench-3store-20260803.json`](results/sysbench-3store-20260803.json).

The 32-table, 10-million-row-per-table prepare comparison also favors Table
Group M1:

| Prepare result | Nightly baseline | Table Group M1 | Improvement |
| --- | ---: | ---: | ---: |
| Logical prepare time | 3,296.030 s | **2,416.324 s** | **1.364x faster** |
| Wall time | 54.934 min | **40.272 min** | **26.69% less** |

The baseline time includes database creation, DDL, explicit pre-splitting, and
row loading. The candidate time includes Table Group DDL and row loading. Both
accepted summaries report 32 tables and 320,000,000 rows with zero failed load
batches or fatal lines.

The fixed Table Group schema deliberately has no `AUTO_INCREMENT`, while the
upstream insert-only workload otherwise sends `id=0` for every MySQL event.
The harness therefore keeps one INSERT per event but generates primary keys
from four disjoint negative INT ranges: 16-thread warm-up, 16-thread
measurement, 32-thread warm-up, and 32-thread measurement begin at
`-2147483648`, `-1610612736`, `-1073741824`, and `-536870912`. The runner uses
the same ranges on both topologies and rejects a phase that exhausts its range.

Because warm-up and measurement are separate Sysbench processes,
`bulk_insert.lua` uses the fixed primary-key offset 0 for warm-up and
1,000,000,000 for measurement. This prevents the second process from replaying
warm-up primary keys. Both topologies use the same offsets, per-thread table
mapping, row shape, and `bulk_insert_next` call sequence.

Materialize and verify the pinned Lua harness before deployment:

```bash
python3 scripts/table-group-m1/sysbench/sysbench_harness.py \
  --source-root /mnt/nvme/src/sysbench-v1.0.20 \
  --binary /mnt/nvme/src/sysbench-v1.0.20/src/sysbench \
  --output /mnt/nvme/table-group-m1-sysbench/harness
```

For the nightly `3 TiDB + 3 TiKV` baseline, start the pinned components, load
the accepted 32x10M dataset, and run the populated matrix from the repository
checkout:

```bash
scripts/table-group-m1/sysbench/restart_baseline_cluster.sh
scripts/table-group-m1/sysbench/prepare_baseline_populated_dataset.sh
scripts/table-group-m1/sysbench/run_baseline_populated_matrix.sh
scripts/table-group-m1/sysbench/run_baseline_bulk_insert_matrix.sh
```

When repeating only `oltp_insert.lua` against an already-used populated
baseline dataset, restore the accepted keyspace first, then run the two fixed
thread counts. The reset happens before measurement and does not alter the
measured SQL:

```bash
scripts/table-group-m1/sysbench/reset_baseline_oltp_insert_rows.sh
scripts/table-group-m1/sysbench/run_baseline_populated_scenario.sh \
  oltp_insert.lua 16
scripts/table-group-m1/sysbench/run_baseline_populated_scenario.sh \
  oltp_insert.lua 32
```

The prepare script requires the MariaDB command-line client on `i4i-test-4` for
the explicit `SPLIT TABLE` statements. Each scenario restart freezes PD leader,
Region, hot-Region, and merge scheduling only after all three TiDB, all three
TiKV, TiProxy, replication health, and pending operators pass their gates.

For the prepared Table Group dataset, stop the nightly components, restore the
`pd-clean1` candidate authority and canonical fragment-leader layout, then run
the candidate matrix:

```bash
scripts/table-group-m1/sysbench/activate_candidate_cluster.sh
scripts/table-group-m1/sysbench/run_candidate_populated_matrix.sh
scripts/table-group-m1/sysbench/run_candidate_bulk_insert_matrix.sh
```

The baseline bulk script creates a unique empty database for each thread count
and verifies 32 tables with zero rows before warm-up. CSE intentionally supports
neither arbitrary database names nor destructive `DROP`/`TRUNCATE` DDL, so each
candidate bulk scenario bootstraps a separate fresh PD and three-CSE runtime,
creates a new 32-fragment Table Group, and admits only `create_database` and
`prepare_ddl` before warm-up. It applies the same leader-layout, timestamp-lease,
replication, scheduler, and TiProxy gates as the populated candidate.

Set `START_AT=workload.lua:threads` to resume either populated matrix at one
uncompleted scenario. Every accepted scenario retains three simultaneous
30-second CPU profiles, component metrics and status snapshots, PD peer state,
TiProxy health, raw output, exact commands, hashes, TPS, P99, ignored errors,
and reconnects. Evidence timestamps preserve the actual execution order; the
report does not assume that separately completed baseline and candidate
scenarios ran in the same order.

Each scenario restart intentionally stops and starts PD, all three storage
processes, the SQL processes, and TiProxy before it admits the runner. During
that pre-run window, PD can temporarily display all three stores as
`Disconnected`. This is expected restart sequencing, not 32-thread overload:
the warm-up starts only after all stores return `Up`, peer/operator checks
converge, and TiProxy is healthy. The accepted 32-thread `oltp_insert` run kept
all stores `Up` with `slow_score=1`, zero process restarts, zero ignored errors,
and zero reconnects throughout the measured workload.

## TPCC CPU Profile and Next Optimization

The merged 16-thread TPCC profiles cover 269.98 seconds of wall time and
198.32 seconds of sampled CPU, or 73.46% sampled CPU across the three CSE
stores. The dominant storage-path costs are:

| Hot path | Flat CPU | Cumulative CPU |
| --- | ---: | ---: |
| `ZSTD_buildSeqStore` | 7.58% | 7.58% |
| `kvengine::compaction::local_compact` | 0.21% | 15.22% |
| `RegionTransaction::acquire_pessimistic_locks` | 0.92% | 14.73% |
| `Storage<ApiV2>::get` | 1.50% | 13.98% |
| `CloudStoreScanner::next_inner` | 1.44% | 9.25% |

Cumulative samples overlap and must not be summed. Parser and planner symbols
do not appear among the dominant flat hotspots, so an instance plan cache is
not the first optimization priority. The evidence supports this order instead:
reduce foreground ZSTD/compaction overlap, eliminate repeated point reads in
local pessimistic locking, specialize point and short-range access below the
CloudStore scanner, then consider row-codec/result-buffer reuse. The exact
profile summary is
[`results/tpcc-cpu-profile-16threads-20260801.json`](results/tpcc-cpu-profile-16threads-20260801.json).

## Historical Nine-Warehouse Three-Store Result

The clean distributed run on 2026-07-31 sustained **58,101.6 tpmC** for 300
seconds after a **58,184.0 tpmC** 60-second warm-up. It used one PD, three CSE
stores, one TiProxy, nine Table Group hash fragments, nine warehouses, and
exactly 16 TPCC threads. This is an epic Table Group milestone because the SQL
entry point, ownership routing, local execution, and strict one-participant 1PC
path all ran together across three storage nodes without TiDB. Its P99 values
are absolute latency evidence only: the dataset has no matched nightly result,
so no latency improvement ratio is calculated.

| Metric | Distributed clean6 result |
| --- | ---: |
| Measurement throughput | **58,101.6 tpmC** |
| Delivery P99 | 50.3 ms |
| New Order P99 | 14.7 ms |
| Order Status P99 | 4.2 ms |
| Payment P99 | 10.0 ms |
| Stock Level P99 | 5.8 ms |
| Post-run standard checks | 99/99 |
| Decoded ownership keys | 13,240,593 |
| Fragment splits / decode rejects / outside-Region keys | 0 / 0 / 0 |

The three-store dataset has nine warehouses while the matched 32-thread
comparison above has 100. Do not calculate a speedup ratio between them.

### Distributed topology and identities

- `i4i-test-1`: CSE Store 4
- `i4i-test-2`: CSE Store 1
- `i4i-test-3`: CSE Store 5
- `i4i-test-4`: PD, TiProxy, go-tpc, and evidence collection
- PD endpoint: `172.31.36.41:2379`
- TiProxy SQL endpoint: `127.0.0.1:6000`
- Table Group identity: keyspace 6, group 50000006, nine hash fragments
- CSE binary SHA-256: `fa938a5779aec2a5f596ce29040777aa12d8afd7d44d4e3eadbb5341f442804b`

All inter-node service ports are private security-group self-ingress. None of
PD, CSE SQL, Raft, or status traffic is exposed to the public Internet.

### Distributed preparation and benchmark procedure

Build and quality-check CSE serially on the build host, then verify the exact
binary hash on all three stores. Do not run concurrent Cargo commands:

```bash
CARGO_TARGET_DIR=/mnt/nvme/src/table-group-m1-cloud-storage-engine/target \
  make -C /mnt/nvme/src/table-group-m1-cse-build format
CARGO_TARGET_DIR=/mnt/nvme/src/table-group-m1-cloud-storage-engine/target \
  make -C /mnt/nvme/src/table-group-m1-cse-build clippy
CARGO_TARGET_DIR=/mnt/nvme/src/table-group-m1-cloud-storage-engine/target \
  make -C /mnt/nvme/src/table-group-m1-cse-build release
```

Start PD, the three CSE stores, and TiProxy with the topology above. Create the
nine-fragment Table Group, verify approximately three fragment leaders per
store, then use the catalog restart sequence required by process-local catalog
snapshots. Every go-tpc invocation deliberately contains literal
`--threads 16`:

```bash
GO_TPC=/mnt/nvme/src/table-group-m1-go-tpc/bin/go-tpc

# When the database is absent, this creates it and exits before loading rows.
"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 16 tpcc --warehouses 9 --table-group-partitions 9 prepare

# Restart all three CSE stores, preserving their data directories and binary.

"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 16 tpcc --warehouses 9 --table-group-partitions 9 \
  prepare --table-group-ddl-only

# Restart all three CSE stores again so every listener recovers the catalog.

"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 16 tpcc --warehouses 9 --table-group-partitions 9 prepare

"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 16 --check-all tpcc --warehouses 9 \
  --table-group-partitions 9 check
```

Capture all three stores' Prometheus endpoints immediately before and after
each workload phase. Run a fixed warm-up followed by the measurement through
TiProxy; deadline-drain semantics allow an in-flight transaction to finish and
then stop each worker without reporting timeout as a workload error:

```bash
"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 16 --time 60s tpcc --warehouses 9 \
  --table-group-partitions 9 run \
  | tee tpcc-warmup-60s-w9-t16.raw

"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 16 --time 300s tpcc --warehouses 9 \
  --table-group-partitions 9 run \
  | tee tpcc-measurement-300s-w9-t16.raw

# The standard post-run profile excludes condition 11 because Delivery removes
# NEW_ORDER rows. Nine warehouses times eleven conditions equals 99 checks.
"$GO_TPC" --host 127.0.0.1 --port 6000 --user root --db tpcc \
  --threads 16 tpcc --warehouses 9 --table-group-partitions 9 check \
  | tee tpcc-postcheck-standard-w9-t16.raw
```

Finally, prove physical ownership independently through PD and scan every key:

```bash
/mnt/nvme/table-group-m1-step8/bin/cse-ctl table-group inspect \
  --pd http://127.0.0.1:2379 \
  --keyspace-id 6 \
  --table-group-id 50000006 \
  > table-group-inspect-after-measurement.raw
```

Reject the run if any worker is missing, a workload error is present, a
capacity admission is not `admit`, any fragment is incomplete or split, any
key fails decoding or lies outside its Region, or the post-run checks are not
99/99. The exact clean6 summary and remote evidence filenames are recorded in
[`results/distributed-3-store-clean6.json`](results/distributed-3-store-clean6.json).

## U5 Consumer Handoff

U5 SQL consumers may use the optional process-scoped local transaction handle
through the narrow cloud-server/test-cluster accessor. The handle is available
only after runtime startup and a complete local lease, Region, and capacity
refresh. Consumers must keep this contract:

- Begin only on a `Running` runtime with one locally leased timestamp, an exact
  immutable Leader pin, and fresh capacity for all six dimensions.
- Use the existing in-process Storage scheduler for reads and mutations; do
  not add a gRPC loopback, remote Region lookup, second MVCC engine, or second
  lock manager.
- Keep every successful mutation within the pinned Region and accept success
  only for apply-complete strict one-participant 1PC.
- Treat `Undetermined` as terminal. Do not retry or rollback after callback
  loss or apply timeout; determined zero-1PC fallback already performs its
  own apply-backed cleanup before returning.
- Stop using the handle after shutdown begins. Shutdown rejects new work, gives
  active handles a bounded interval to drop and schedule pessimistic-lock
  cleanup, and drains submitted callbacks before the storage engines are
  closed.

## Schema And Pin Policy

- JSON artifacts currently use schema `1.0`. Readers accept compatible `1.x` additions and reject an unknown major version.
- Repository identities use full 40-character Git SHAs. Tool identities include component selector, resolved binary path, SHA-256, and version/commit output.
- The baseline database components are resolved once from TiUP nightly and then frozen in `control/tool-pins.json`; later candidate and final comparison rounds must reuse those resolved pins.
- The benchmark uses the explicit `bench:v1.12.0` wrapper and official go-tpc v1.0.12 payload at source commit `688d62f3be7ea6b68c2bb5fbbeb925bde681fb05` and binary SHA-256 `864cf82c57ffdfb74a8d75644dcf3b4943ca264e16f684618f340bb0e9ce719d`.
- Any source, tool, topology, resource, dataset, or run-profile change creates a new experiment ID. Existing sealed bundles are never rewritten.

## Repository References And Preservation

The step-by-step procedure above depends on the following retained branches. The
full commit IDs were verified with `git ls-remote` on 2026-08-04. Fetch the
listed branch and verify its commit before building; do not substitute a moving
default branch or an unpinned local checkout.

| Component | Retained repository | Branch | Commit |
| --- | --- | --- | --- |
| CSE / embedded SQL | [tidbcloud/cloud-storage-engine](https://github.com/tidbcloud/cloud-storage-engine/tree/codex/table-group-m1) | `codex/table-group-m1` | `70b3da2df55eedf069efd01330f7163afbfb7dea` |
| PD | [dbsid/pd](https://github.com/dbsid/pd/tree/codex/table-group-m1) | `codex/table-group-m1` | `3768d7db25656c2cb5f578904e21be034bed9ecf` |
| TiUP | [dbsid/tiup](https://github.com/dbsid/tiup/tree/codex/table-group-m1) | `codex/table-group-m1` | `9f6ebb7edc26ca0ba53b9f4a70de22388f865910` |
| go-tpc | [dbsid/go-tpc](https://github.com/dbsid/go-tpc/tree/codex/table-group-m1) | `codex/table-group-m1` | `e93d1899f0615750c65ee2d62a4a9436b8f549c9` |
| TiProxy | [dbsid/tiproxy](https://github.com/dbsid/tiproxy/tree/codex/table-group-m1) | `codex/table-group-m1` | `08abc4590125b43c5033b628115c85f076773d0b` |
| kvproto transaction protocol | [dbsid/kvproto](https://github.com/dbsid/kvproto/tree/codex/table-group-m1-txn-protocol-v1) | `codex/table-group-m1-txn-protocol-v1` | `8a3d9d56c2bb32a24e858af8a2628a6f152e9e79` |

The TiDB Rust parser/planner/executor source remains an upstream design
reference at [pingcap/tidb `hparser-integration/rust`](https://github.com/pingcap/tidb/tree/hparser-integration/rust).
It is not part of the retained product branch set: the local TiDB checkout is
an intentionally dirty `release-8.5` worktree, so no unreviewed TiDB commit is
claimed or pushed here.

A preservation check from any clean clone is:

```bash
git ls-remote https://github.com/tidbcloud/cloud-storage-engine.git refs/heads/codex/table-group-m1
git ls-remote https://github.com/dbsid/pd.git refs/heads/codex/table-group-m1
git ls-remote https://github.com/dbsid/tiup.git refs/heads/codex/table-group-m1
git ls-remote https://github.com/dbsid/go-tpc.git refs/heads/codex/table-group-m1
git ls-remote https://github.com/dbsid/tiproxy.git refs/heads/codex/table-group-m1
git ls-remote https://github.com/dbsid/kvproto.git refs/heads/codex/table-group-m1-txn-protocol-v1
```

The output must match the commit column exactly. Keep this README and the
referenced branches together when archiving a benchmark bundle; the branch
names alone are not sufficient provenance.

## Evidence Layout

Evidence is retained under:

```text
/mnt/nvme/table-group-m1/experiments/<experiment-id>/
```

The experiment contains source/tool/host/topology manifests, rendered configs, durable data, raw command output, process inventories, telemetry, and run bundles. `bundle-index.json` is written last and records the relative path, byte size, type, and SHA-256 of every artifact.

Validation is fail-closed and cumulative. Unknown major schema versions, unsafe paths, missing/unindexed files, checksum drift, short warm-up or measurement commands, wrong concurrency, cgroup OOM deltas, failed checks, workload errors, durability drift, and component process drift are reported together.

## Tests

The validator and configuration tests use only the Python standard library and do not compile CSE:

```bash
python3 -m unittest discover -s scripts/table-group-m1/tests -p 'test_*.py' -v
```

Run them on the control host for quick feedback and again on `web3-i4i` after source synchronization. CSE Cargo commands, when later required, run only on `web3-i4i` and never concurrently.

## Recovery

- A failed command keeps its stdout, stderr, timing, and exit metadata when a run directory exists.
- An interrupted measured run remains unsealed and cannot validate.
- Re-run preflight after host/process/port changes.
- Stop only through `topology stop`; it verifies the exact recorded systemd unit first.
- Do not delete invalid bundles. Their rejection reasons are part of the experiment record.
- A source, tool, topology, durability, dataset, or run-profile change requires a new experiment identity.
