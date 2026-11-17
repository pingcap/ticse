# Configuration reload: runtime application audit

This inventory covers PR 2's controller API, **not an HTTP reload endpoint**.
File read, digest verification and cloud resolution must execute in the resolver
closure passed to `ConfigController::reload`, under its writer guard. The
`ReloadContext::resolve_candidate` adapter attaches the startup-only comparison
to a resolved candidate; it is not a file-protocol implementation.

## Application boundaries

Only named leaves are admitted; newly added fields default to restart-only.
Candidates are validated before admission. A mixed supported/unsupported request
dispatches nothing. Managers still use the same dispatch implementation as POST.

| Manager / admitted fields | Startup and runtime consumer | Preconditions / completion boundary | Evidence |
|---|---|---|---|
| Log: `level`, `txn-info-logging` | Startup logger; logger level and transaction-info global switches | Existing synchronous setters finish before return | Existing `test_change_logconfig`; controller admission tests |
| Storage: committed/resolved lock-hint origin policies | `StorageRuntimeConfig::new`; storage and coprocessor request snapshots | Full config validation parses rules; `LockHintConfig::update` atomically replaces one shared policy | `test_reload_applies_shared_request_settings_and_rejects_ignored_changes`; existing lock-hint behavior tests |
| Storage: `enable-get-in-read-pool`, `read-through-lock-cache-size`, range-scan checkpoint cadence/time slice, batch-get and cloud-store checkpoint cadences | Startup runtime-config creation; each future request reads the same shared atomics | Setter publication; in-flight requests keep their original policy | Same reload test; existing storage read-reschedule and point-get tests |
| Storage: `extra-cf-scan-mode`, `max-txn-file-locks-per-region`, `scheduler-async-resolve-lock-batch-interval` | Scheduler construction; subsequent command/lock-resolution admission | Synchronous scheduler-owned atomics; no pool-mode dependency | Same reload test; existing scheduler command and async-resolve tests |
| Storage: `max-ts.action-on-invalid-update` | Concurrency-manager construction and live max-ts checks | Full candidate validation; existing synchronous error-policy setter | `test_reload_updates_live_max_ts_error_policy_but_rejects_deferred_drift` exercises an invalid TSO-confirmed update |
| Storage: `io-rate-limit.max-bytes-per-sec` | Startup IO limiter; same limiter on subsequent IO | Synchronous limiter publication | Storage reload test reads the live limiter |
| Server: `enable-txn-protocol-admission`, `rpc-worker.request-enabled`, `rpc-worker.response-enabled` | Startup shared switches; request admission and creation of new stream tasks | Synchronous shared atomic setters; existing streams keep their task executor | Server config/reload tests; `RpcWorkerSwitches` direction tests |
| Server: `grpc-memory-pool-quota` | gRPC ResourceQuota construction; same shared quota | Existing in-place gRPC quota resize completes | Existing server-config runtime path |
| Server: `cop-max-resp-size` | Endpoint construction; request response limits | Delegated coprocessor manager precheck; shared atomic publication | Coprocessor config-manager tests |
| Kvengine: remote worker/coprocessor addresses, minimum block size/process duration, number of ranges, TopN maximum pushdown rows | `RemoteContext` receives the manager's `VersionTrack`; providers/dispatch decisions load it for future work | Config validation; synchronous publication to the shared track. These are not the constructor-captured load-aware knobs | Remote-dispatcher consumer tests; existing online-config tests |
| Kvengine: `compaction-old-data-ratio`, `compaction-old-data-size` | Startup `Options`; `Shard::check_need_gc_compaction` loads the same options | Existing synchronous option setters | Config-manager tests; old-data GC behavior tests |
| Kvengine: `file-gc-compaction-min-interval` | Startup options; engine trigger admission loads the same atomic | Synchronous option setter | Config-manager interval test |
| Kvengine IA: remote-read/local-write maximum throughput | Startup IA manager; the same IO limiters used by subsequent segment IO | IA must already be enabled; limiter setters finish synchronously | IA manager rate-limit test plus config-manager precheck tests |
| Kvengine IA: IA-to-standard transition throughput, region concurrency and wait timeout | Startup `TransitionLimiter`; future schema-worker admission and materialization | Shared preparation validates nonzero concurrency/timeout; synchronous limiter setters, including with IA disabled | Transition/config-manager tests |
| Rfengine: `lightweight-backup` | Startup DFS-worker enablement; service/DFS worker state machine | Startup must have constructed DFS worker and async WAL. Existing dispatch waits for the DFS-worker transition callback | `rfengine_online_config` runtime test; manager precheck tests |

Rfengine enablement acknowledges the running worker's **mode**, not object-store
health or a durable backup boundary. Disable is not a WAL Flush barrier.

## Conservative exclusions

| Registered manager / fields | Why restart is required |
|---|---|
| Storage flow control | Dispatch intentionally ignores these changes. |
| Storage scheduler pool size | Conditional on a separated pool and submitted to pool machinery without a reload completion boundary. |
| Storage block cache | Backend-specific failure and capacity clamping/rounding; no shared, complete non-mutating admission check in this series. |
| Storage `max-ts.max-drift` | The active derived limit changes on a later TSO refresh, not when the allowance setter returns. |
| Storage IO priorities | Cloud startup constructs its limiter without replaying priority overrides; dispatch-only setters do not establish cold-start equivalence. |
| Storage remaining fields | Not part of the audited consumer set; no inferred support from config metadata. |
| Kvengine IA capacity, capacity ratio and shrink step | Live caps change on a later size notification, not at dispatch completion. Disabled IA can ignore throughput updates; denied in that mode. |
| Kvengine file-GC ratio/overlap/L3 | Candidate hints are refreshed later by leader ticks; option publication alone does not establish their application. |
| Kvengine other fields | No opt-in from snapshot publication alone. In particular load-aware remote-dispatch controls are captured by `RemoteContext::new`. |
| Server other fields | Channel/service constructor captures and optional-quota no-op behavior; a track update alone proves insufficient. |
| Read pool | Schedules worker tasks without waiting for execution. |
| Raftstore | Mixes VersionTrack publication, constructor-captured consumers, conditional changes, and unacknowledged IO-worker/pool work. No blanket opt-in. |
| CDC / pessimistic transaction | Worker scheduling does not acknowledge application. CDC registration is also startup-conditional. |
| Resource metering / resource control | Notifiers/event publication do not wait for all consumers. |
| Backup | Service registration is startup-conditional; tuning includes background adjustment and constructor captures. |
| Split | Publishes live config, but not all consumer boundaries have proof; no blanket opt-in. |
| Memory | Allocator/backend-specific behavior, including build-dependent support; no unconditional runtime eligibility claim. |
| Unregistered managers and scalar/root changes | Legacy controller acceptance cannot establish application. |

All legacy updates retain their acceptance/persistence behavior. A successful
legacy update without a manager or without an opted-in application boundary loses
runtime certainty. Errors/panics after entering dispatch also lose certainty, and
only completed modules enter the controller snapshot. Later successful updates
cannot clear uncertainty. POST persistence errors after proven application do not
invalidate the runtime evidence.

## Comparison boundary

PR 1 intentionally compares serde-visible configuration only, plus captured early
memory throttling behavior. It does not implement the attached original plan's
typed-equality coverage guard or supplement serde-omitted runtime fields. Those
limitations, and flattened raftstore unknown-key detection, remain unchanged.
No HTTP reload route is exposed by this PR; the HTTP release must explicitly
resolve its comparison and diagnostic contract before claiming full convergence.
