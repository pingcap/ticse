# Cached TiKV MVCC probe

This test utility sends bounded API-v2 Get, Prewrite, Commit and Rollback RPCs
to explicitly supplied Full peers. It contains no PD client, timestamp oracle,
region discovery, automatic lock resolver or hidden routing fallback. Every
endpoint must belong to the supplied testbed namespace. Credentials are not
accepted; request data arrives on stdin as one JSON batch.

The kvproto replacement matches the PD witness companion. Build a Linux probe
with `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o /private/path/kv-probe .`.
Record the source revision and binary SHA-256 before copying it into the owned
benchtoolset Pod. The TiKV server image need not change to run this client.

A PD-unavailable recovery test must prewrite each transaction **before**
reserving its commit/read timestamps and stopping PD. The durable locks prevent
resolved-ts from advancing over those commits. Commit RPCs must remain gated
until the controller verifies that the Full process is stopped; triggering a
probe before fault injection alone does not establish that writes occurred
after the fault. Compare the committed value's digest with a distinct staged
value, and retain the original value/version for cleanup. Never invent new
timestamps or claim that TSO-dependent SQL works while PD is unavailable.

Timestamp preparation must check that the returned TSO is nonzero. An explicit
read transaction can read an unlocked fixture row, obtain `@@tidb_current_ts`
in that same session, and roll back. Use an unlocked anchor when reserving
commit/read timestamps after prewrite, so timestamp preparation cannot resolve
or wait on the transaction being tested. A standalone metadata query returning
zero is not a timestamp reservation.

Each request supplies its exact peer, Region epoch, encoded transaction key,
timestamp and deadline. `key` and optional `value` use JSON base64 encoding.
The envelope supplies the physical cluster ID, numeric keyspace ID/name,
namespace and parallelism. Responses preserve Region and key errors so the
controller can retry cached Full peers without consulting PD. A Get with
`return_value=false` reports only the value size and SHA-256; preparation may
explicitly request the raw value.

The client is wired into `run.py recover-log --pd-down` and
`recover-snapshot --pd-down` for the single-Region, low-density fixture.
High-density benchmarks continue to use their frozen measurement recipe.

The independent Python lifecycle in `../native_probe.py` prepares a distinct
valid SQL row image, restores its original payload, prewrites through cached
Full routes, and only then reserves commit/read timestamps using a separate
unlocked row. Its private journal survives uncertain RPCs and controller
restart. `commit` verifies the exact stopped Full/PD process and container
identities before and after committing and reading back the desired digest;
the fault phase issues no SQL, TSO or PD requests. `cleanup` restores owned
faults, resolves uncertain transactions and conditionally restores the original
payload. Run cleanup only after the previous controller has stopped.

After installing the digest-verified binary and recording
`artifacts/cached-kv-probe-install.json`, a normal, no-fault RPC smoke test can
run after every steady window is terminal:

```sh
python3 native_probe.py smoke --directory "$RUN_DIR" \
  --anchor-table density_probe --anchor-row 0
```

This smoke command changes the existing `probe` row temporarily and checks
cleanup. It never stops processes and is not PD-unavailable recovery evidence.
Fault-mode `prepare` retains the controller's low-density/calibration preflight;
`commit --failed-store <id>` cannot run on a high-density profile.

Install before recovery using the local source-bound build proof:

```sh
python3 run.py install-native-probe --directory "$RUN_DIR" \
  --native-probe-binary "$PROBE_BINARY" \
  --native-probe-build-proof "$PROBE_BUILD_PROOF"
python3 run.py recover-log --directory "$RUN_DIR" --pd-down
```

The JSON build proof contains `source_commit`, `binary_sha256`, and `sources`
mapping `main.go`, `go.mod` and `go.sum` to their SHA-256 digests. Installation
checks those current source files, the Linux/amd64 ELF header and the copied
binary digest. A missing or changed installation fails before fault injection.

The recovery controller freezes replica/merge as well as leader/Region/hot
scheduling before isolating F, retains the prewritten lock through log or
snapshot recovery, proves typed transfer, and commits/reads while Full and PD
are still stopped. It then restores faults, resolves the native transaction,
and restores the exact scheduling configuration, including on failure.
SQL checksum is taken before prewrite and checked after cleanup. Recovery
labels have independent journals; after a controller crash, for example:

```sh
python3 native_probe.py cleanup --directory "$RUN_DIR" \
  --label log-recovery-pd-down
```

Grouped low-density `node-fault --pd-down` also uses this lifecycle, with one
independent transaction per affected density-table Region and an unlocked
`probe` row as the timestamp anchor. It rechecks membership and commit
watermarks after prewrite, validates every lock's lifetime before injection,
and applies one shared fault deadline to all Commit/Get operations. It restores
processes before cleaning every row and restoring PD scheduling. The full
density checksum is verified after cleanup.

For a stopped controller with multiple journals, `native_probe.py cleanup-all`
restores owned faults, attempts every valid owned journal, reports invalid or
foreign journals without modifying them, and restores the scheduling journal.
These commands do not establish new SQL transactions while TSO is unavailable;
remote PD-unavailable validation of the new wiring has not run yet.
