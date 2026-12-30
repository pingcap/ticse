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

### Offload decision

TiKV decides where a DAG or DB9 request that passes the static checks runs, in
this order:

1. With `remote-coprocessor-load-aware` on and the TiKV process CPU ratio idle,
   the request runs locally whatever its size. The switch can be changed online.
2. With `remote-coprocessor-num-ranges-enable` off, requests with more than one
   range run locally. The switch defaults to on and can be changed online.
   With the switch on, requests with at least
   `remote-coprocessor-num-ranges` ranges (default 8192) skip the blocks-size
   estimate when TiKV's CPU is busy or load-aware routing is off.
   DAG requests at this threshold also need a history of expensive executions
   for the same scan pattern.
3. Otherwise the request offloads when its estimated blocks size reaches
   `remote-coprocessor-min-blocks-size` (lowered for long queries). A request
   with a lazy remote pattern also needs its pattern window to say so.
   TiKV estimates all ranges for requests with up to 1,000 ranges. For larger
   requests, it estimates 10 evenly spaced groups of 100 consecutive ranges
   together and scales the result by the total range count divided by 1,000.

`tikv_coprocessor_remote_decision_total{result,reason}` records one primary,
low-cardinality reason for each decision. Requests routed remotely use these
reasons:

- `blocks_size`: the estimated blocks size reaches the configured minimum, or
  the enabled range-count check passes it.
- `long_query_blocks_size`: query age lowers the minimum blocks-size threshold.
- `lazy_pattern_blocks_size` / `lazy_pattern_duration`: historical executions
  of a lazy remote pattern exceed the size or duration threshold. Size takes
  precedence when both match.
- `cpu_busy`: the load-aware state allows remote execution after a busy signal.
- `no_cpu_signal`: no usable CPU signal is available, so routing fails open to
  remote execution.

The first three appear only when load-aware is off. Requests kept local use
these reasons:

- `cpu_idle`: the load-aware state prefers local execution.
- `multiple_ranges`: the range-count switch is off and the request has more
  than one range.

On a CPU that is not idle, single-range requests below the blocks-size minimum
run locally without a reason. The metric records a single primary reason per decision, so
its per-reason QPS sums to the total decision QPS without double counting.

`tikv_coprocessor_remote_decision_duration_seconds{reason}` records the process
time of each request that got a reason and ran locally, including remote
requests that fell back to local. Remote runs are not recorded, because their
process time on TiKV excludes the wait for the cop-worker.

### ANALYZE and SQL CHECKSUM routing

For new ANALYZE and SQL CHECKSUM requests, TiKV uses the dedicated worker at
`kvengine.remote-worker-addr` when it is set. When that address is empty, TiKV
uses `kvengine.remote-coprocessor-addr` regardless of scan size. If both
addresses are empty, TiKV executes these requests locally.

Both addresses can be changed online. New requests use the updated addresses.
In-flight requests, including retries and all items of an ANALYZE batch, keep
the worker selected when the request entered TiKV.

### tikv-worker side

The tikv-worker using `/coprocessor` endpoint to handle the offload request.

- Decode the request to get the memtable data and snapshot data.
- Construct the SnapAccess using the received memory table data and snapshot change set.
- Reads the SST files in the cachefs.
- Handle the request via `parse_request_and_handle_remote_cop`.

### Coprocessor cache data version

For the full protocol and CSE implementation details, see
[Coprocessor Cache In Cloud Storage Engine](coprocessor_cache.md).

TiDB's coprocessor cache follows the same validation shape as HTTP cache:

- TiDB sends a cache-enabled coprocessor request.
- TiKV returns a normal response with `cache_last_version`.
- TiDB stores the request, response, and `cache_last_version`.
- On the next identical request, TiDB sends `cache_if_match_version`.
- TiKV compares that version with `SnapshotExt::get_data_version()`.
- If the version is unchanged for a unary request, TiKV returns an empty
  response with `is_cache_hit` set, and TiDB fills the result from its local
  cache.

For rfstore, `SnapshotExt::get_data_version()` is backed by the kvengine
snapshot's captured `write_sequence`, which represents the applied Raft index of
the data snapshot. Local coprocessor execution uses the store snapshot directly,
so the version is naturally preserved.

Remote coprocessor execution is different because TiKV serializes a `SnapAccess`
into ChangeSet bytes plus memtable data, and the worker reconstructs a new
snapshot before executing the DAG. The ChangeSet does not transport the
captured `write_sequence`: `Snapshot.data_sequence` represents persisted shard
data and must not be reused as an in-memory apply sequence.

Instead, the production TiKV offload path keeps the source `SnapAccess` in
`RemoteDagDispatcher`. The worker reports `can_be_cached` after checking its
reconstructed snapshot. The origin separately remembers newer WRITE_CF versions
filtered from serialized memtables and locks found before dispatch, then vetoes
worker cache admission if either exists. It also overwrites `cache_last_version`
with the retained snapshot's `write_sequence`. That is the same captured applied
index used by local cache validation, without extending or overloading the
worker snapshot protocol.

Remote workers do not perform the cache-hit fast path. In the TiKV offload
route, the TiKV endpoint checks unary `CachedRequestHandler` eligibility after
snapshot acquisition and before constructing any remote handler, so a
cache-valid unary request never reaches `tikv-worker`.
The rebuilt offload request preserves `Request.is_cache_enabled` so that remote
DAG execution can check for newer timestamps. The origin dispatcher combines worker and origin
cache-admission evidence and adds `cache_last_version` before responding to
TiDB.

Normal responses are admitted to TiDB's cache only when TiKV sets
`can_be_cached`. CloudStore therefore opts into newer-timestamp checking for DAG
execution. Scans and incremental gets keep reporting uncacheable results when
they observe a write or lock newer than the request timestamp, because TiDB's
coprocessor cache key does not include the timestamp. If no newer data is
observed, the response can carry `can_be_cached = true` together with the
snapshot `cache_last_version`.

### Large remote TopN paging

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
max-tasks-per-keyspace = 65536
max-read-cpu-ratio = 0.0
```

When enabled, HTTP `/coprocessor` snapshot construction, IA prefetch, scan and
response encoding run as one request on the keyspace-fair
`cop-worker` pool, with the same effective thread count as `worker-server`.
`thread-pool-size-factor` continues to use the existing CPU-quota formula. There
is no additional thread-count knob or CPU cap. The separate gRPC delegate path
keeps its existing execution policy. Tokio drives network IO and handles initial
request decoding and admission. The coprocessor limiter retains its policy.
Within each keyspace, ready task slices run in FIFO order. Yielded or woken tasks
join the tail. The worker does not apply multilevel priority based on accumulated
query execution time. Keyspace fairness and cooperative time slicing still apply.

The task owns its permit and tracker through encoding, and snapshot accounting
until scan finishes. Prefetch and scan IO waits are cancellable. Started snapshot
construction must drain non-abortable blocking file work before releasing those
owners. This also applies during shutdown, which has no hard drain deadline.
See the [worker lifetime rules](../../components/cloud_worker/MAINTAINER_GUIDE.md#optional-keyspace-fair-execution).
OFF retains eager DFS task spawning, prefetch JoinError handling and the
tracker boundary after snapshot construction.

TiKV sends the same absolute Unix deadline in milliseconds in
`x-tikv-coprocessor-deadline-ms` on every remote HTTP coprocessor attempt, including Analyze batches. Serial batches reserve merge time from the capped budget. Workers
cap the original timeout by the time left at decode and use a monotonic
clock thereafter. Hosts must synchronize clocks. A fast worker clock can
expire a request early and a slow clock can extend work beyond TiKV's wait.
Older workers ignore the header. Workers retain the original timeout when
the header is absent and reject malformed or repeated values with HTTP 400.

Single HTTP DAG requests share one `coprocessor-limiter.wait-timeout` budget
(default `100ms`) across keyspace and global permits. Set `0ms` for immediate
admission. The wait budget is best effort. A ready permit can win when the
timer is also ready. If a DAG permit wait fails, request expiry takes precedence
over a capacity rejection.
With fairness enabled, the pool also checks its per-keyspace task limit before
enqueueing. If any check fails due to exhaustion, the worker releases acquired
permits and returns
HTTP 503 with `x-tikv-coprocessor-busy: permits` before execution. Only this
response allows TiKV to retry a DAG twice with 0–10 ms jitter against the
configured service. Backend selection depends on the load balancer. Further
rejections use the service backoff. All attempts share the dispatch deadline.
The `cancelled` event counts fast attempts the dispatcher stopped awaiting.
The `response` event of `tikv_coprocessor_permit_retry_total` counts completed
HTTP exchanges accepted for decoding, including protobuf error responses.

Both modes anchor the deadline to the handler start before admission.
ON uses the remaining budget through encoding. Queued request types
return HTTP 503 with `wait_timeout` when the permit wait expires.
Both modes report unary request expiry immediately before execution as HTTP 500 with
`process_timeout` and protobuf `server_is_busy` when requested. ON also uses
this response for queued execution and prefetch expiry. ON request statistics include snapshot
IA reads, while OFF starts tracking after snapshot construction.

Validation requires a time slice of 100-100000 microseconds, precharge at most
1000000 microseconds and more than one task per keyspace. Any nonzero or nonfinite
`max-read-cpu-ratio` is rejected because worker CPU caps are unsupported. The
shared read-pool stack default is 10 MiB. Fair execution uses the configured
slice, default 1 ms, while the disabled path keeps its legacy 3 ms slice.

The Cloud Worker Service dashboard reports worker/keyspace queue sampling, slice
wait, group count and poll CPU/wall time. These metrics do not establish victim
latency protection by themselves. Use a real OFF/ON workload comparison for that.
Worker response tracing still shares `ExecDetailsV2.read_pool_task_details` with
the originating CSE node, which can overwrite it. Worker logs and metrics retain
worker attribution. A separate protobuf field is deferred.

The Worker Synchronous IA Reads panel shows
`kv_engine_ia_cop_worker_sync_read_total` per instance since process start. Any
positive value indicates an unexpected synchronous IA path. Ensure the scraper
retains this metric. `/metrics` omits zero counters, so missing data does not
prove zero reads and a rate-only alert can miss the first observed event.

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
