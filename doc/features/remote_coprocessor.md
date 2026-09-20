# Remote Coprocessor Functionality

This document elaborates the key code path associated with the **Remote Coprocessor** feature, presented in the sequence of processing procedure.

There are two different implementations of  the remote coprocessor. The main call path of the first way is `tidb` -> `tikv-worker` -> `tikv` -> `tikv-worker` -> `tidb`. The second way's call path is `tidb` -> `tikv` -> `tikv-worker` -> `tikv` -> `tidb`. The second way is easier to operate in the production environment, so we use the second way to enable the remote coprocessor.

## First way

### tidb-server side

The code is housed in [tidb-server](https://github.com/tidbcloud/tidb-cse/pull/395):

- The tidb-server configures the remote-coprocessor address in the config file.
- It utilizes a session variable to regulate the usage of the remote coprocessor.
- When enabled, coprocessor requests are directed to the remote-coprocessor address, bypassing the tikv-server.

### tikv-worker side

The tikv-worker, running a `RemoteCopServer`, handles the remote-coprocessor requests.

Upon receipt of the `Coprocessor` request, the tikv-worker:

- Constructs a `DelegateRequest` and dispatches it to the tikv-server.

### tikv-server side

Upon receipt of the `DelegateRequest`, the tikv-server:

- Executes `check_memory_locks`.
- Acquires the `SnapAccess` and forms a `CloudStore`.
- Checks locks and assembles the memory table data via `new_memtable_iterator`.
- Responds to the tikv-worker with the collected memory table data and snapshot change set.

### tikv-worker side

Upon receipt of the `DelegateResponse`, the tikv-worker:

- Constructs the SnapAccess using the received memory table data and snapshot change set.
- Reads the SST files in the Moka cache. If a cache miss occurs, it reads from S3.
- Handle the request via `parse_request_and_handle_remote_cop`.

## Second way

### tikv-server side

The tikv-server can be configured to offload resource-intensive coprocessor requests to remote workers. Before the offloading, the tikv-server check the range blocks of the coprocessor request. If the size exceeds the threshold, tikv-server will offload the request to the remote worker.
This can significantly improve service stability in the case of unexpected large queries exhaust the cluster resource.

example config:
```
[kvengine]
remote-coprocessor-addr = "http://127.0.0.1:19000/coprocessor"
remote-coprocessor-min-blocks-size = 32000000
remote-coprocessor-topn-max-pushdown-rows = 50000
```

- The `remote-coprocessor-addr` parameter specifies the address of the remote coprocessor worker to which heavy coprocessor requests will be offloaded.
- The `remote-coprocessor-min-blocks-size` parameter defines the blocks size threshold for offloading a coprocessor request to the remote worker.
- The `remote-coprocessor-topn-max-pushdown-rows` parameter limits which
  non-partition TopN operators are pushed down to the remote worker. Its default
  is 50,000, and zero disables the policy. For a larger TopN, TiKV sends
  `TopN.limit - 1` as the paging size so the worker returns resumable source
  batches instead of building and draining the entire TopN heap in one batch.

The tikv-server encodes the offload request with related memtable and snapshot data, and then dispatches the encoded request to worker using http/https.

### tikv-worker side

The tikv-worker using `/coprocessor` endpoint to handle the offload request.

- Decode the request to get the memtable data and snapshot data.
- Construct the SnapAccess using the received memory table data and snapshot change set.
- Reads the SST files in the cachefs.
- Handle the request via `parse_request_and_handle_remote_cop`.

For a worker-first rolling upgrade, an upgraded tikv-worker can temporarily
apply the same TopN paging policy to requests from older TiKV servers:

```
cop-topn-max-pushdown-rows = 50000
```

The worker setting defaults to zero. With zero, the worker does not decode the
nested DAG or change its paging size. After all TiKV servers have been upgraded
and `remote-coprocessor-topn-max-pushdown-rows` is active there, reset the worker
setting to zero; finite paging from the upgraded TiKV servers is passed through
without a second DAG decode.

Both settings are row-count heuristics, not hard response-memory limits. Choose
a lower threshold if the workload contains wide rows, and continue to monitor
remote response sizes and process memory during rollout.

### cop-limiter

The cop-limit is configured on the tikv-worker to throttle the coprocessor requests when the memory
usage exceeds the threshold to avoid OOM.

example config:
```
[cop-limiter]
high-mem-ratio = 0.8
wait-min-duration = "100ms"
wait-max-duration = "3s"
sample-ttl = "60s"
```

When the memory usage above `high-mem-ratio`, the cop-limiter will throttle the coprocessor requests.
Each throttled request will wait until the memory usage drops below the `high-mem-ratio`.
To avoid thundering herd, a single wait sleeps for a random duration between `wait-min-duration` and `wait-max-duration`.
Each request's response size is sampled and collected in a sliding window to calculate each keyspace's throughput.
The `sample-ttl` defined the sliding window duration.

### HTTP worker keyspace fairness

The optional worker executor is configured at startup. Restart workers after
changing any field in this section.

```toml
[coprocessor-fairness]
enabled = false
use-wall-time = true
max-time-slice-us = 1000
slice-precharge-us = 0
max-tasks-per-keyspace = 2048
max-read-cpu-ratio = 0.0
```

When enabled, the HTTP `/coprocessor` execution stage uses the keyspace-fair
`cop-worker` pool, with the same effective thread count as `worker-server`.
`thread-pool-size-factor` continues to use the existing CPU-quota formula. There
is no additional thread-count knob or CPU cap. The separate gRPC delegate path
is unaffected. Snapshot construction, IA prefetch and response encoding use
Tokio, and the coprocessor limiter retains its existing policy.

Validation requires a time slice of 100-100000 microseconds, precharge at most
1000000 microseconds and more than one task per keyspace. Any nonzero or nonfinite
`max-read-cpu-ratio` is rejected because worker CPU caps are unsupported. The
shared read-pool stack default is 10 MiB. Fair execution uses the configured
slice, default 1 ms, while the disabled path keeps its legacy 3 ms slice.

The Cloud Worker Service dashboard reports worker/keyspace queue sampling, slice
wait, group count and poll CPU/wall time. These metrics do not establish victim
latency protection by themselves. Use a real OFF/ON workload comparison for that.

Regression fixtures (repository-pinned Rust toolchain):

```sh
cargo test -p cloud_worker --features 'testexport cloud_server/testexport' --lib coprocessor_pool::tests
cargo test --package tests --test cloud_engine --features testexport test_http_worker_fairness_request_routes
cargo test --package tests --test cloud_engine_failpoints --features 'testexport failpoints' test_remote_coprocessor
```

`DagTest::with_worker_options` and `DagTest::execute_http` in
`tests/cloud_engine/engine_basic/test_remote_coprocessor.rs` provide the real HTTP
worker and serialized-snapshot fixture. `TikvWorkerOptions::coprocessor_fairness`
and `threads_cnt` freeze the executor posture and capacity. A subsequent local
victim/offender experiment can reuse these entrypoints with separate request
keyspaces and an unchanged victim offered workload. Correctness tests do not
measure multi-tenant protection or production incident severity.
