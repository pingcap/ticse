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

This client is not yet wired into `run.py`'s fault controller. High-density
benchmarks continue to use their frozen measurement recipe; the probe is for
the subsequent low-density recovery scenarios.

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
`commit --failed-store <id>` cannot run on a high-density profile. Automatic
fault-controller integration remains pending.
