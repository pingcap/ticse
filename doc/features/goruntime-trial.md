# Moving parts of a store to shared goroutine workers

`server.shared-worker-count` moves the whole request path of a store to one
set of threads: network, reads, scheduler commands, apply and the raft loop.
Those threads run goroutines (`vendor/tidb-goruntime`). The feature
`goruntime-trial` adds switches that move only some of the parts, beside the
store's normal threads and ports, so that a cost can be traced to one part. It
also adds counters. Ordinary builds have neither.

Use the switches only on a local cluster with disposable data: the extra port
accepts writes. It listens on 127.0.0.1 and uses the store's TLS settings.

## Build and run

```sh
cargo build --locked --release -p tikv-server --no-default-features \
    --features jemalloc,goruntime-trial
CSE_READ_TRIAL_PORT=50162 CSE_READ_TRIAL_THREADS=2 \
    target/release/tikv-server "$@"
```

| Variable | Effect |
| --- | --- |
| `CSE_READ_TRIAL_PORT` | Opens the extra port, 1024–65535. Without it, the other variables do nothing. |
| `CSE_READ_TRIAL_THREADS` | Number of shared threads, 2 by default. |
| `CSE_RAFT_TRIAL=on` | Raft messages between stores. |
| `CSE_SCHED_TRIAL=on` | Scheduler commands. |
| `CSE_APPLY_TRIAL=on` | Apply. |
| `CSE_LOOP_TRIAL=on` | The raft loop. |
| `CSE_READS_TRIAL=on` | Reads that otherwise run in the read pool. |
| `CSE_PATH_TRIAL=on` | All five. One of the variables above set to `off` keeps that part on its own threads. |
| `CSE_DEFER_READS_TRIAL=1` | A cold read waits on the read pool and not on a shared thread. |
| `CSE_RAFT_TRIAL_PEERS` | `STORE_PORT:TRIAL_PORT,...`: where the other stores listen for raft messages. |

PD advertises only the store's normal port. Direct the client's store
connection to the extra port, and check `cse_trial_commands_total` before you
attribute a result to it.

## What needs a Tokio runtime

Nothing on the shared threads does. Sockets, `accept`, name lookup and timers
are those of `tidb-goruntime`, as in Rust TiDB, and HTTP/2 is hyper 1 with a
goroutine timer. A debug build asserts that no Tokio runtime is entered there,
so a hidden Tokio timer or socket panics in the tests. The `tokio` crate is
still used for what needs no runtime: the `AsyncRead` and `AsyncWrite` traits,
channels and `select!`.

Methods that the shared listener does not have go to the store's grpcio
server over a private connection. Background services such as backup, object
storage and the status server keep their own Tokio runtimes.

## Updating the scheduler

`vendor/tidb-goruntime` is a copy of `rust/crates/tidb-goruntime` in
`ngaut/tidb`. Do not edit it. Change it there, then run
`vendor/tidb-goruntime/update.py`.
