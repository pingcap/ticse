# Table Group Milestone-1 Benchmark Harness

This directory freezes and validates the TiUP nightly TPCC baseline used by the Table Group Milestone-1 work. It invokes the TiUP `bench` component (`tiup bench tpcc`), commonly described as TiUP benchmark TPCC. It is an experiment harness, not a product runtime component.

## Fixed Primary Profile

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

The configuration loader and command-line parser both reject any request above 16 threads. The primary `run` command additionally requires exactly 16.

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

The Gate F1 validator requires fresh six-dimension capacity evidence, zero errors/refills/2PC/non-Raft internal RPC, one participant and one apply-complete 1PC per measured commit, all required stage P99 values, bounded raw latency samples, CPU/RSS/IO/network telemetry, raw command output, and exact source/config hashes. Formal validation additionally requires more than 74,847.3 commits per minute and total commit P99 no greater than 37.7ms.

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

The three-store dataset has nine warehouses while the frozen formal baseline
has 100. Do not calculate a formal speedup ratio between them. The comparable
100-warehouse Gate U7 result remains the 90,826.7 tpmC, 3.64x result documented
below.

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
The formal profile requires more than 74,847.3 tpmC, three times the frozen
24,949.1 tpmC nightly baseline, in addition to the per-transaction P99 gates.
It owns exactly one PD and one CSE, forbids TiDB and TiProxy, and requires every
workload and check command to contain the literal `--threads 16`. The formal
profile uses a 60-second warm-up and a 300-second measurement; the mechanics
profile is intentionally short and can validate harness mechanics only.

### Formal result: an epic 3.64x milestone

The sealed formal run `gate-u7-formal-07fa82e007-a` is valid and Gate eligible.
It delivered **90,826.7 tpmC**, versus the frozen TiUP nightly baseline of
24,949.1 tpmC: **3.64x throughput, or a 264% increase**. This is an epic
optimization milestone for the direct Table Group architecture.

| Metric | Nightly baseline | Table Group M1 | Gate result |
| --- | ---: | ---: | --- |
| Throughput | 24,949.1 tpmC | **90,826.7 tpmC** | PASS, 3.64x |
| Delivery P99 | 100.7 ms | **27.3 ms** | PASS |
| New Order P99 | 37.7 ms | **8.9 ms** | PASS |
| Order Status P99 | 25.2 ms | **4.2 ms** | PASS |
| Payment P99 | 28.3 ms | **5.8 ms** | PASS |
| Stock Level P99 | 32.5 ms | **9.4 ms** | PASS |

The formal profile used 100 warehouses, exactly 16 threads, a 60-second
warm-up, and a 300-second measurement. The candidate topology was one PD plus
one CSE with one replica and no TiDB or TiProxy. The comparison baseline used
one PD, one TiKV, and one TiDB with one replica. Its frozen reference run used
a 600-second warm-up and a 1,800-second measurement. The result is therefore a
specific milestone comparison under the pinned profiles, not a universal
production performance claim.

The result also passed all four dataset checks with zero invalid rows: 1,200
warehouse/plan pairs after prepare, 1,200 before the run, 1,100 after the run,
and 1,100 after restart. CSE recovered the same catalog from the same data
directory with the same binary in 2.72 seconds. The measured run had no
workload errors and no cgroup OOM-event delta. The independent validator
returned `valid=true`, `gate_eligible=true`, and `violations=[]`.

The machine-readable summary, including source and binary hashes, is
[`results/gate-u7-formal-07fa82e007-a.json`](results/gate-u7-formal-07fa82e007-a.json).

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

To audit the historical formal result, recreate its exact source pins and run
the independent validator without modifying the sealed evidence:

```bash
install -d target
jq \
  '.gate_u7.source_pins = {
    cse: "07fa82e007ee21eb02c1489833e8c7326a629dd0",
    kvproto: "b69b6b2956e3e2ef121072a28f21120882ad1993",
    pd: "3819d5f0e0f86ce388a08937c5cfab5be58859c2"
  }' \
  scripts/table-group-m1/config/gate-u7.json \
  > target/gate-u7-final-07fa82e007.json

python3 scripts/table-group-m1/tg_m1.py gate-u7-validate \
  --config target/gate-u7-final-07fa82e007.json \
  --run gate-u7-formal-07fa82e007-a
```

The expected validator result is:

```json
{
  "gate_eligible": true,
  "schema_version": "1.0",
  "valid": true,
  "violations": []
}
```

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

The Gate F0 reference evidence is experiment `b47b014218c48ce1f7454764`, run `baseline-d6b07f070d84b2fb`. Its sealed bundle validated with no violations at 24,949.1 tpmC. This single early run freezes an approximate target only; the final result still requires at least three interleaved valid runs per side.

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
