# Table Group Milestone-1 Benchmark Harness

This directory freezes and validates the TiUP nightly TPCC baseline used by the Table Group Milestone-1 work. It invokes the TiUP `bench` component (`tiup bench tpcc`), commonly described as TiUP benchmark TPCC. It is an experiment harness, not a product runtime component.

## Matched 32-Thread Three-Store Comparison

On 2026-08-01, Table Group M1 sustained **102,742.3 tpmC**, compared with
**41,011.5 tpmC** from the classic TiDB/TiKV baseline. The result is an epic
architecture optimization milestone: **2.505x throughput (+150.52%)** while
removing all three TiDB servers from the candidate topology.

| Metric | Classic baseline | Table Group M1 | Improvement |
| --- | ---: | ---: | ---: |
| Measurement tpmC | 41,011.5 | **102,742.3** | **2.505x** |
| Warm-up tpmC | 41,288.8 | **103,762.1** | 2.513x |
| New Order P99 | 37.7 ms | **16.8 ms** | 2.24x lower |
| Delivery P99 | 121.6 ms | **46.1 ms** | 2.64x lower |
| Payment P99 | 30.4 ms | **9.4 ms** | 3.23x lower |
| Order Status P99 | 19.9 ms | **5.2 ms** | 3.83x lower |
| Stock Level P99 | 23.1 ms | **10.5 ms** | 2.20x lower |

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

## Fixed Primary Profile (Legacy Single-Store Gate)

- Execution host: SSH alias `web3-i4i`, expected hostname `ip-172-31-29-109`
- Dataset: TPCC, 100 warehouses
- Client concurrency: exactly 16 threads
- Warm-up: 600 seconds
- Measurement: 1800 seconds
- Baseline topology: one PD, one TiKV, one TiDB, one replica, no TiFlash or monitoring stack
- Durability: persistent `/mnt/nvme` storage, WAL enabled, Raft `sync-log` enabled
- Resource guard: 12 CPU equivalents and 48 GiB maximum experiment memory, with TiKV shared block cache fixed at 24 GiB and TiKV memory usage limit fixed at 40 GiB; start requires at least 48 GiB available host memory and every measured run requires at least 6 GiB runtime headroom
- Supplemental concurrency: only 4, 8, or 16 threads
- Benchmark tooling: explicit TiUP `bench:v1.12.0` wrapper with its go-tpc payload pinned to official v1.0.12; the newer payload stops only between complete transactions, so deadline cancellation is not misreported as a workload error

The legacy harness configuration loader and command-line parser both reject any
request above 16 threads. Its primary `run` command additionally requires
exactly 16. The separate matched three-store procedure above uses the extended
go-tpc Table Group profile, which accepts exactly 16 or 32 threads.

## Safety Boundaries

- Every remote mutation is below `/mnt/nvme/table-group-m1`.
- SSH hostname verification happens before remote mutation.
- Source sync may delete stale files only inside each dedicated experiment-owned source directory; it excludes `.git`, build output, credentials, and AI-DLC documents and never deletes elsewhere.
- Lifecycle operations manage only the recorded experiment systemd unit and slice.
- Existing Databend services and reserved ports are observed but never stopped, moved, reniced, or reconfigured.
- A competing build, insufficient host capacity, swap, preferred-port conflict, component restart, failed check, workload error, or incomplete evidence invalidates the run.
- Every measured run records the cumulative cgroup `memory.events` counters before and after the workload and requires zero `oom`, `oom_kill`, and `oom_group_kill` delta.
- No secret-like environment or command value is retained in command metadata.

## Command Sequence

Run commands from the clean CSE worktree:

```bash
cd /Users/chenhuansheng/Documents/GitHub/db9-ai/table-group-m1-cloud-storage-engine

scripts/table-group-m1/tg-m1 pin
scripts/table-group-m1/tg-m1 sync
scripts/table-group-m1/tg-m1 bootstrap
scripts/table-group-m1/tg-m1 preflight
scripts/table-group-m1/tg-m1 topology start
scripts/table-group-m1/tg-m1 prepare --threads 16
scripts/table-group-m1/tg-m1 check --threads 16 --label after-prepare
scripts/table-group-m1/tg-m1 run --side baseline --threads 16
```

The `run` command prints the generated run ID. Seal and validate it after checking that the command completed:

```bash
scripts/table-group-m1/tg-m1 seal --run baseline-<run-id>
scripts/table-group-m1/tg-m1 validate --run baseline-<run-id>
scripts/table-group-m1/tg-m1 topology stop
```

The commands are deliberately separate. Bootstrap, sync, preflight, topology, dataset, run, seal, and validation can each be retried independently. A sealed bundle is immutable; changed inputs produce a different experiment identity.

## Gate F1 Local Transaction Probe

Gate F1 is a direct in-process CSE ceiling probe, not a SQL or final TPCC result. Its candidate configuration is `config/gate-f1.json`; both smoke and formal profiles enforce exactly 16 clients and 100 warehouse-shaped key domains.

Run and validate the short mechanics profile first:

```bash
scripts/table-group-m1/tg-m1 gate-f1-run --profile smoke
scripts/table-group-m1/tg-m1 gate-f1-seal --run gate-f1-smoke-<run-id>
scripts/table-group-m1/tg-m1 gate-f1-validate --run gate-f1-smoke-<run-id>
```

A valid smoke bundle is explicitly not Gate eligible. After correctness and quality gates pass, the formal profile runs the fixed 600-second warm-up and 1800-second measurement:

```bash
scripts/table-group-m1/tg-m1 gate-f1-run --profile formal
scripts/table-group-m1/tg-m1 gate-f1-seal --run gate-f1-formal-<run-id>
scripts/table-group-m1/tg-m1 gate-f1-validate --run gate-f1-formal-<run-id>
```

The Gate F1 validator requires fresh six-dimension capacity evidence, zero
errors/refills/2PC/non-Raft internal RPC, one participant and one apply-complete
1PC per measured commit, all required stage P99 values, bounded raw latency
samples, CPU/RSS/IO/network telemetry, raw command output, and exact source and
config hashes.

Gate F1 smoke output is mechanics evidence only: a valid smoke bundle keeps
`gate_eligible=false` because it uses the short profile. It must not be quoted
as final TPCC or formal Gate F1 evidence. Formal runs remain capped at exactly
16 clients to protect the EC2 host and run only after remote format, clippy,
targeted tests, failpoint regressions, and source/hash checks are clean.

## Distributed Three-Store Result: An Epic Architecture Milestone

The clean distributed run on 2026-07-31 sustained **58,101.6 tpmC** for 300
seconds after a **58,184.0 tpmC** 60-second warm-up. It used one PD, three CSE
stores, one TiProxy, nine Table Group hash fragments, nine warehouses, and
exactly 16 TPCC threads. This is an epic Table Group milestone because the SQL
entry point, ownership routing, local execution, and strict one-participant 1PC
path all ran together across three storage nodes without TiDB.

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

## Gate U7 TPCC Query And Transaction Gate

Gate U7 is the source-current direct CSE gate for the embedded SQL TPCC path.
It owns exactly one PD and one CSE, forbids TiDB and TiProxy, and requires every
workload and check command to contain the literal `--threads 16`. This legacy
harness documentation is retained for maintainers; its old performance result
is intentionally omitted from this README.

### End-to-end formal procedure

Run all control commands from the clean CSE worktree. First pin and synchronize
the source, then run CSE compilation and quality gates on `web3-i4i`:

```bash
cd /Users/chenhuansheng/Documents/GitHub/db9-ai/table-group-m1-cloud-storage-engine

scripts/table-group-m1/tg-m1 pin
scripts/table-group-m1/tg-m1 sync

ssh web3-i4i \
  'cd /mnt/nvme/table-group-m1/src/cloud-storage-engine && \
   make format && \
   make clippy && \
   make release && \
   python3 -m unittest discover -s scripts/table-group-m1/tests -p "test_*.py" -v'
```

Freeze the exact CSE, kvproto, and PD commits into a run-local configuration.
The formal validator rejects a dirty source tree or any SHA mismatch:

```bash
BASE_CONFIG=scripts/table-group-m1/config/gate-u7.json
CSE_SHA=$(git rev-parse HEAD)
KVPROTO_REPO=$(jq -r '.paths.repositories.kvproto.local' "$BASE_CONFIG")
PD_REPO=$(jq -r '.paths.repositories.pd.local' "$BASE_CONFIG")
KVPROTO_SHA=$(git -C "$KVPROTO_REPO" rev-parse HEAD)
PD_SHA=$(git -C "$PD_REPO" rev-parse HEAD)
RUN="gate-u7-formal-$(git rev-parse --short=12 HEAD)-$(date -u +%Y%m%dT%H%M%SZ)"
CONFIG="target/${RUN}.json"

install -d target
jq \
  --arg cse "$CSE_SHA" \
  --arg kvproto "$KVPROTO_SHA" \
  --arg pd "$PD_SHA" \
  '.gate_u7.source_pins = {cse: $cse, kvproto: $kvproto, pd: $pd}' \
  "$BASE_CONFIG" > "$CONFIG"
```

Run the formal gate and then invoke the validator independently against the
sealed bundle:

```bash
scripts/table-group-m1/tg-m1 gate-u7-run \
  --config "$CONFIG" \
  --profile formal \
  --run "$RUN"

python3 scripts/table-group-m1/tg_m1.py gate-u7-validate \
  --config "$CONFIG" \
  --run "$RUN"
```

One `gate-u7-run` invocation performs and records this complete sequence:

1. Verify the host, pinned repositories, binaries, resource limits, ports, and
   absence of competing build or database processes.
2. Start exactly one owned PD and one owned CSE, create the Table Group, and
   prepare all 100 warehouses through the embedded MySQL endpoint.
3. Inspect Table Group ownership and run all 12 TPCC consistency plans for all
   warehouses.
4. Restart CSE once to refresh the timestamp lease, then repeat the full
   pre-run consistency check.
5. Run the fixed 60-second warm-up and 300-second measured TPCC workload with
   literal `--threads 16`, collecting counters, process inventories, RSS, and
   telemetry throughout.
6. Run the post-workload consistency check, inspect catalog/Region/Table Group
   ownership, gracefully restart the same CSE binary on the same data
   directory, and run the post-restart check.
7. Stop only the owned units, verify that processes and ports are released,
   write `bundle-index.json` last, and fail closed on any missing, changed, or
   invalid artifact.

Run mechanics after source, format, and focused tests are clean:

```bash
scripts/table-group-m1/tg-m1 gate-u7-run \
  --config scripts/table-group-m1/config/gate-u7.json \
  --profile mechanics \
  --run gate-u7-mechanics-<run-id>
python3 scripts/table-group-m1/tg_m1.py gate-u7-validate \
  --config scripts/table-group-m1/config/gate-u7.json \
  --run gate-u7-mechanics-<run-id>
```

`valid=true` with `gate_eligible=false` is the expected mechanics result and
must not be reported as the formal exit gate. The formal run is only valid when
all five TPCC transaction types have at least 100 successful samples, zero
errors, all sealed P99 ceilings, 1,200/1,200 prepare automatic and pre-run
`--check-all` results, 1,100/1,100 pinned default post-run and post-restart
results, complete one-Region and one-Shard ownership, a successful restart,
zero 2PC, internal execution RPC, lease refill, OOM, split, or residue evidence,
and bounded resource telemetry. Condition 11 is load-only because Delivery
removes `NEW_ORDER` rows. The runner seals `bundle-index.json` last; the
validator reparses raw stdout/stderr and rejects any missing, drifted, or
unindexed artifact. The pinned go-tpc v1.0.12 lazily initializes per-operation
histograms without rechecking under its write lock, so one concurrently
initialized worker cohort can be omitted from the client summary. Gate U7 uses
the internally consistent server transaction, commit, proof, and inspection
counters as the authority and accepts only a non-negative client-summary tail
no larger than the fixed 16 threads.

Gate U7 evidence is stored below
`/mnt/nvme/table-group-m1/evidence/gate-u7/<run-id>/`. Do not reuse or rewrite
sealed bundles. The owned runner must stop only its recorded units and release
its candidate ports; the unrelated compression playground remains untouched.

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
