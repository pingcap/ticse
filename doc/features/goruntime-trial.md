# Comparing TiCSE RPC executors on loopback

This experiment adds two plaintext TiKV endpoints to a local development
store. Use an isolated single-store cluster with disposable data. Both
endpoints can write to the store, have no client authentication and omit
proxy forwarding. The server rejects the trial when TLS is configured.
Keep the normal grpcio port for PD discovery, Raft and cluster traffic.

## Simplified normal-port runtime gate

For tests that should not put a local TCP proxy in front of TiKV, the same
opt-in feature can select the runtime that serves the **normal store port**
configured by `server.addr` (for example `20160`):

```sh
CSE_READ_RUNTIME=goruntime CSE_READ_RUNTIME_THREADS=2 \
TIDB_GOROUTINE_IDLE_SPIN_US=0 target/release/tikv-server "$@"
```

`CSE_READ_RUNTIME` accepts `grpcio` (the default), `tokio` /
`tonic-tokio`, and `goruntime` / `tonic-tidb-goruntime`. A selector file can
be used instead with `CSE_READ_RUNTIME_FILE=/tmp/cse-route`; its trimmed
contents use the same values. This gate is plaintext only and is rejected on
TLS stores. Do not combine it with `CSE_READ_TRIAL_PORT`.

When a tonic runtime is selected:

- The advertised store port (`server.addr`, also advertised to PD as the
  store address) is served directly by the selected tonic executor.
- The original grpcio server still runs for Raft, deadlock detection,
  backup/CDC/import/diagnostics and other control-plane services, bound on
  `server.addr` port + 1. TiKV's own store-address resolver rewrites cluster
  targets to that internal port, so PD and external clients keep seeing the
  normal advertised port while TiKV-to-TiKV traffic stays on grpcio.
- User client traffic reaches the selected tonic listener without a proxy.
  The listener covers BatchCommands and the common standalone TiKV RPCs
  (get/batch-get/scan/prewrite/pessimistic-lock/commit/cleanup/rollback/
  txn-heartbeat/check-txn-status/check-secondary-locks/scan-lock/resolve-lock/
  delete-range/MVCC lookup), plus health check, `SplitRegion`,
  `UnsafeDestroyRange`, `GetStoreSafeTS`, `Coprocessor`,
  `DelegateCoprocessor` and `CheckLeader`.
- `CSE_READ_RUNTIME_THREADS` sets the tonic worker thread count on the
  selected listener (falling back to `CSE_READ_TRIAL_THREADS`, default two).
- `cse_trial_commands_total{listener="tokio|goruntime"}` counts accepted
  BatchCommands and unary requests on the normal-port listener; `grpcio`
  counts remain on the original BatchCommands handler. Unsupported paths
  increment `kind="unsupported"` and return UNIMPLEMENTED.

This is a development and performance-comparison gate, not a production
authentication or rolling-upgrade implementation.

## Build and run

From the repository root, using its pinned toolchain, run

```sh
cargo build --locked --release -p tikv-server --no-default-features \
    --features jemalloc,goruntime-trial
```

Start the resulting binary with your usual local development arguments and
these environment variables, choosing two free consecutive ports.

```sh
CSE_READ_TRIAL_HOST=127.0.0.1 CSE_READ_TRIAL_PORT=50162 CSE_READ_TRIAL_THREADS=2 \
TIDB_GOROUTINE_IDLE_SPIN_US=0 target/release/tikv-server "$@"
```

| Endpoint | Transport and executor |
| --- | --- |
| Configured store address | Original grpcio service |
| `CSE_READ_TRIAL_HOST` at the base port | tonic on Tokio |
| `CSE_READ_TRIAL_HOST` at base plus one | tonic on tidb-goruntime |

`CSE_READ_TRIAL_HOST` defaults to `127.0.0.1` (loopback only). For isolated
pod-network testbeds it can be set to `0.0.0.0` or a specific interface IP;
because the trial endpoints have no authentication, do not expose them to
shared or untrusted networks. The base port must be in 1024–65534. Without
the variable there are no extra listeners. The thread count applies to
**each** trial pool and defaults to two. Set `CSE_READ_TRIAL_POOL` to `tokio`
or `goruntime` to open only that endpoint and start only its pool. The default,
`both`, suits comparing them in one process. Use a single pool to compare
against grpcio, so that the other pool's idle threads don't count. Restart the
process to change either setting.
The feature also instruments native BatchCommands for comparison. Ordinary
builds exclude the runtime, the listeners and the counters.

## Check the endpoints

With the example ports, a Python client with grpcio installed can call
GetStoreSafeTS using an empty protobuf request. This checks dispatch and
framing. This revision returns a default response for that RPC.

```python
import grpc

for port in (50162, 50163):
    with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
        call = channel.unary_unary("/tikvpb.Tikv/GetStoreSafeTS")
        assert call(b"", timeout=5) == b""
```

Check the store's metrics endpoint for increments of
`cse_trial_commands_total` with `kind="safe_ts"` and each of the
`tokio` and `goruntime` listener labels. For data workloads direct
the client's store connection to one port at a time. PD advertises only
the original port. Compare equal rates and worker counts first and check
the per-listener counts before attributing a result to an executor.

With grpcio-health-checking installed too, the standard health client works on
the same ports and must report the status the original port reports.

## What runs where

Tokio accepts both connections. If only the goroutine endpoint is open, a
single-threaded Tokio runtime on the control thread does that. On the
goroutine port the accepted socket is removed from Tokio and registered with
the scheduler's network poller. Hyper connection and stream futures run via
`proc::spawn_io`. A Tokio handle supplies runtime context while polling. The
other port uses the same tonic codec and dispatch on Tokio. Comparing those
ports isolates executor and socket handling changes. Comparing against grpcio
also changes the RPC implementation.

Both trial ports support KvGet, KvBatchGet, MvccGetByKey, GetStoreSafeTS,
SplitRegion, UnsafeDestroyRange and BatchCommands. The normal-port gate
additionally serves the standalone transaction RPCs, MvccGetByStartTs,
Coprocessor, DelegateCoprocessor and CheckLeader listed above. The last reuses
TiCSE's request handlers, batcher, response IDs and health feedback.
SplitRegion and UnsafeDestroyRange share their code with the grpcio handlers.
The ports also answer `/grpc.health.v1.Health/Check` from the store's own
health state. TiDB's client needs that to use a store again after an RPC
timeout. Health Watch is not implemented. The HTTP/2 stream and connection
receive windows come from `server.grpc-stream-initial-window-size`.

The trial does not implement grpcio's codec offload, proxy or full RPC
surface. Unsupported methods return UNIMPLEMENTED. With its default batching,
TiDB still sends GetLockWaitInfo, for `information_schema.data_lock_waits`, to a
TiKV store; it remains unsupported. With `tikv-client.max-batch-size = 0` it
sends every KV request as a unary RPC, and methods outside the list above fail
here. Other services on the store address, such as ImportSST, backup and
diagnostics, exist only on the original port. Storage workers and Raft keep
their existing execution model.

The scheduler subset under `vendor/tidb-goruntime` comes from
[ngaut/tidb at 856e5be868](https://github.com/ngaut/tidb/tree/856e5be868ccc3ab78d20502bfb36317565f7d20/rust/crates/tidb-goruntime).
The local changes provide the standalone manifest, select only scheduler
dependencies, omit a spin helper for the excluded lock module, and add
accepted-socket registration and loopback tests. They also watch a socket for
write space only while a write is blocked, because macOS otherwise wakes an
idle worker for every acknowledged response. Run the focused test with

```sh
cargo test --manifest-path vendor/tidb-goruntime/Cargo.toml --lib accepted_socket_round_trips
```
