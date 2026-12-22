# Comparing TiCSE RPC executors on loopback

This experiment adds two plaintext TiKV endpoints to a local development
store. Use an isolated single-store cluster with disposable data. Both
endpoints can write to the store, have no client authentication and omit
proxy forwarding. The server rejects the trial when TLS is configured.
Keep the normal grpcio port for PD discovery, Raft and cluster traffic.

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
`CSE_READ_TRIAL_PORT` there are no extra listeners. The thread count applies
to **each** trial pool and defaults to two. Restart the process to change it.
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

## What runs where

Tokio accepts both connections. On the goroutine port the accepted socket
is removed from Tokio and registered with the scheduler's network poller.
Hyper connection and stream futures run via `proc::spawn_io`. A Tokio
handle supplies runtime context while polling. The other port uses the
same tonic codec and dispatch on Tokio. Comparing those ports isolates
executor and socket handling changes. Comparing against grpcio also
changes the RPC implementation.

Both trial ports support KvGet, KvBatchGet, MvccGetByKey, GetStoreSafeTS,
SplitRegion, the gRPC health check (`/grpc.health.v1.Health/Check`) and
BatchCommands. The health check replies `SERVING` because TiDB client-go
probes store addresses and treats UNIMPLEMENTED as an unreachable store;
SplitRegion is needed during TiDB startup/bootstrap table splitting.
BatchCommands reuses TiCSE's request handlers, batcher, response IDs and
health feedback. The trial endpoints still omit grpcio's codec offload,
proxy forwarding and the rest of the full RPC surface; other methods return
UNIMPLEMENTED.
Storage workers and Raft keep their existing execution model.

The scheduler subset under `vendor/tidb-goruntime` comes from
[ngaut/tidb at 856e5be868](https://github.com/ngaut/tidb/tree/856e5be868ccc3ab78d20502bfb36317565f7d20/rust/crates/tidb-goruntime).
The local changes provide the standalone manifest, select only scheduler
dependencies, omit a spin helper for the excluded lock module, and add
accepted-socket registration and a loopback test. Run the focused test with

```sh
cargo test --manifest-path vendor/tidb-goruntime/Cargo.toml --lib accepted_socket_round_trips
```
