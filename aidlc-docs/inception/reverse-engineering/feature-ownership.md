# TiDB Feature Ownership and Migration Boundaries

## Source Baseline

- TiDB reference worktree: `/Users/chenhuansheng/Documents/GitHub/db9-ai/tidb`.
- Observed branch: `release-8.5`.
- The worktree contains unrelated user files and must remain read-only.
- An exact TiDB source commit must be frozen before compatibility tests or code
  migration begin.

## Feature Map

| Feature | TiDB ownership | Existing CSE foundation | Missing product boundary |
| --- | --- | --- | --- |
| Distributed transaction | `pkg/sessiontxn`, `pkg/kv`, TiKV client transaction layer, session/executor lifecycle | `src/storage/local_txn`, Storage/MVCC, PD leases, Table Group pins | Multi-participant coordinator, primary/secondary protocol, retry/resolve, deadlock, async/1PC selection, undetermined recovery |
| Parser | `pkg/parser` grammar, AST, MySQL types/errors | sqlparser-rs plus exact binder | MySQL grammar parity, charset/collation, modes, hints, privileges, prepared metadata, diagnostics |
| Planner/optimizer | `pkg/planner`, statistics, expression and property frameworks | small physical enum and workload plans; TiDB query crates | logical algebra, costing/stats, access paths, joins/aggregates/sort/limit, partition pruning, index lookup and local-cache physical operator |
| Executor | `pkg/executor`, distsql, expression/chunk runtime | local get/scan/mutation and TPCC/Sysbench operators | general iterator/vectorized operators, spill, cancellation, memory quotas, remote participants, error compatibility |
| Instance plan cache | `pkg/planner/core/plan_cache*.go`, especially `plan_cache_instance.go`; tests under `casetest/instanceplancache` | connection-local prepared-template `HashMap` | instance key, immutable plan clone/rebind, parameter compatibility, memory accounting/eviction, schema/stats/privilege invalidation |
| Online DDL | `pkg/ddl/ddl.go`, job submitter/scheduler/worker, owner manager, reorg/backfill, notifier, ingest | atomic table bundle catalog DDL, membership transitions, cloud workers, ChangeSets | durable job schema/state machine, owner failover, schema lease/version publication, reorg checkpoints, cancel/rollback, GC, mixed versions |
| Lightning physical import | `pkg/lightning`, backend/local/external, checkpoints, verification, importer | ImportSST service, `sst_importer`, `IngestFiles` ChangeSet, kvengine ingest | TiDB key/schema encoding parity, engine lifecycle, range split, retry/checkpoint, checksum/conflict, cleanup, security and version contracts |
| `IMPORT INTO` | `pkg/executor/import_into.go`, `pkg/executor/importer`, `pkg/disttask/importinto` | worker runtime, import primitive, DFS | SQL job lifecycle, distributed task scheduler, source connectors, encode/sort, local/global sort, progress/cancel/resume, conflict and checksum |
| Global sort | `pkg/ddl/backfilling_merge_sort.go`, `backfilling_dist_scheduler.go`, `pkg/disttask/importinto`, `pkg/lightning/backend/external` | DFS multipart IO and remote worker model | sorted-run format, partition planning, merge scheduler, integrity, retention/cleanup, range-aware ingest |
| DFX | No exact `DFX` identifier found in the TiDB source scan | metrics, status server, profiling, evidence harness | Term must be defined before a parity claim; likely diagnostics/observability scope cannot be inferred safely |

## Instance Plan Cache Reference

TiDB's `instancePlanCache` is a process-wide, lock-free cache keyed first by a
string cache key and then by compatible parameter types. It tracks total memory
and plan count atomically, rejects inserts above a hard limit, and performs
serialized eviction toward a soft limit using last-used timestamps.

CSE currently recompiles each prepared SQL on each connection and stores the
result in that connection's bounded `HashMap`. Adding only a shared map would
be incorrect. The cache needs an immutable/shareable plan representation and a
complete key containing at least normalized SQL, database/keyspace, schema and
catalog versions, SQL mode, charset/collation, parameter types, privilege or
tenant context, optimizer settings, statistics generation, and physical
capability/locality class.

## Distributed Transaction Boundary

The existing local runtime should remain the one-participant fast path. A new
coordinator should own a set of participant capabilities:

- one local participant can use the current in-process runtime;
- remote participants require a Rust client/protocol with Region cache,
  backoff, leader retry, lock resolution, and deadlines;
- commit protocol selection must be explicit and evidence-backed;
- any locality or topology change after prepare must preserve atomicity rather
  than downgrade to a best-effort local result;
- client-visible errors and retryability must match TiDB behavior.

## Online DDL Boundary

The current catalog transition is useful as the atomic metadata publication
primitive. It is not the job engine. The Rust rewrite needs separate durable
records for job intent, owner fencing, state/substate, schema versions, physical
reorg ranges, checkpoints, error/retry counts, cancel/rollback, cleanup, and
history. Data backfill and index build results should enter kvengine through
idempotent ChangeSets.

## Import Boundary

The storage service already supports file transport and ingest, so the first
import compatibility milestone should preserve existing TiDB/Lightning file
and key contracts instead of inventing a second physical format. Admission
must validate keyspace/Table Group ownership, schema version, file ranges,
checksums, encryption metadata, idempotency token, and target fragment before
Raft proposal.

## Web3 Benchmark Boundary

`hbx-web3` Q1/Q2/flex queries are parameterized MySQL `SELECT *` statements
with deterministic 200-value wallet/token pools, configurable seed,
concurrency 16 by default, and `LIMIT 100`. The candidate must support the same
SQL text and result ordering. A matched profile must additionally prove:

- identical restored rows, schema, local secondary indexes, query seed,
  parameter stream, projection, warmup, duration, concurrency, and client path;
- baseline index-lookup Region/RPC fanout and returned-row count;
- candidate index scan, local row lookup count, cache hit/miss, and zero remote
  execution fallback;
- ordered full-row equivalence for sampled and exhaustive comparison runs;
- QPS, P50/P90/P95/P99/max, CPU profile, memory, errors, retries, and store
  health;
- a predeclared pass threshold. The current provisional interpretation of
  "order of magnitude" is at least 10x.
