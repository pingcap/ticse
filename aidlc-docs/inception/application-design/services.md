# Service Orchestration

## Service Boundaries

Table Group M1 has four orchestration planes:

1. **Online SQL plane** in each CSE server: protocol, compile/cache, execute,
   and transaction coordination.
2. **Control plane** in CSE plus PD/TiProxy: routing authority, catalog/schema,
   job ownership, feature/version compatibility, and backend health.
3. **Worker plane** in `tikv-worker`: DDL reorg, import encode, sort, merge,
   checksum, and cleanup.
4. **Evidence plane** across all processes: bounded metrics, logs, traces,
   profiles, status, audit, and immutable qualification summaries.

No plane may mutate replica state directly. Online mutations use the
transaction protocol and file installation uses Raft-applied ChangeSets.

## Prepared Query Service

### Prepare

1. Protocol validates connection, TLS, authorization, database, SQL size, and
   capability limits.
2. Parser creates an AST and normalized SQL without retaining parameter values.
3. Catalog Service returns immutable catalog, statistics, privilege, and
   physical-capability generations.
4. Plan Cache builds the full key and attempts compatible parameter-type
   lookup.
5. On a miss, SQL Compiler binds, optimizes, and returns an immutable plan plus
   metadata and dependency set.
6. Plan Cache admits or rejects the plan according to memory limits. Rejection
   does not reject the statement.
7. Session assigns a connection-local statement ID and returns MySQL metadata.

### Execute

1. Protocol decodes and bounds binary parameters.
2. Compiler revalidates cached dependencies and safely binds runtime values.
3. Transaction Service begins with session isolation, mode, deadline, resource,
   security, and trace context.
4. Executor runs operators only through the transaction handle.
5. Autocommit commits; explicit transactions retain the handle in the session.
6. Protocol maps exact values, ordering, warnings, errors, and certainty to the
   client. Diagnostics records only bounded redacted evidence.

Stale plan dependencies trigger recompile, never execution followed by
best-effort correction.

## Local Transaction Service

1. Transaction Service routes the first key and proves all current keys belong
   to one locally led READY fragment.
2. Local Participant Adapter begins through the existing
   `LocalTransactionApi`, pinning Region, epoch, leader, Shard, ranges,
   authority generation, and capacity.
3. Reads, scans, locks, and mutations use in-process Storage.
4. Commit revalidates the immutable pin and requires strict one-participant
   1PC plus apply completion.
5. The outcome records one participant, zero remote execution RPCs, and apply
   completion.

Any new key outside the local participant promotes the coordinator to a
distributed transaction before commit. It must not be rejected merely to keep
the local metric or accepted as a local-only partial transaction.

## Distributed Transaction Service

### Participant discovery

1. Each key/range is resolved against one routing generation.
2. One participant object is created per Region leader; the local Region may
   use Local Participant Adapter.
3. Region epoch changes refresh only the affected route under bounded retry.
4. Participant set, primary key choice, transaction size, TTL, and commit
   protocol eligibility are finalized before prewrite completes.

### Commit

1. Validate all buffered constraints, duplicate assertions, deadlines, and
   resource limits.
2. Choose strict 1PC only for one proven participant; choose async commit only
   when timestamp and participant conditions are satisfied; otherwise use 2PC.
3. Prewrite primary and secondaries with a stable transaction/request identity.
4. Maintain lock TTL while client/coordinator work remains valid.
5. Obtain or derive a legal commit timestamp and commit according to the
   selected protocol.
6. Classify each error as retryable, non-retryable, deadlock, timeout,
   conflict, duplicate, or undetermined.
7. Resolve or record incomplete secondaries without changing the client-visible
   primary outcome.

### Failure recovery

- Coordinator restart reads durable identity/status and checks the primary.
- Participant/leader loss refreshes routing and retries idempotent commands.
- Client disconnect cancels unsubmitted work, rolls back definite uncommitted
  work, and preserves recovery for uncertain commits.
- PD outage consumes only valid prefetched leases; exhaustion fails closed.
- Duplicate replay returns the original stable outcome or continues recovery.
- A network timeout after a possible commit returns undetermined, never a
  guessed rollback.

## Web3 Local Index Lookup Service

1. Compiler recognizes a general secondary-index access path with required
   ordering and `LIMIT 100`; it does not match hbx-web3 SQL text.
2. Optimizer compares local index lookup against other legal plans using
   selectivity, ordering, row count, cache behavior, memory, and RPC fanout.
3. Local operator scans index entries and resolves row handles within the same
   fragment through process-local caches and Storage.
4. Operator verifies row visibility, index/table consistency, order, and
   result projection under one transaction snapshot.
5. Evidence records index entries, local row lookups, cache hits/misses,
   returned rows, participants, remote RPCs, and fallback count.

The authoritative Web3 profile requires zero remote row-lookup execution. A
fallback is reported and fails the locality gate rather than being hidden.

## Online DDL Service

### Submission and ownership

1. Protocol/compiler validates DDL and authorization against a catalog
   snapshot.
2. DDL Job Service commits a versioned job with expected schema version and
   idempotent operation token.
3. One owner campaigns through a lease/fence service. All scheduling,
   checkpoint, and publication calls include the current fence.
4. Recovery scans nonterminal jobs and reconstructs legal next actions from
   durable state; it does not infer completion from temporary files.

### Metadata-only transition

1. Owner advances legal schema states in TiDB-compatible order.
2. Catalog publication uses Transaction Service and compare-and-set schema
   version semantics.
3. Catalog event invalidates dependent plans and informs sessions/routing.
4. Old transactions retain their permitted schema snapshot; new transactions
   observe the new public version.

### Reorganization

1. Owner partitions physical work by owning Table Group fragment and bounded
   key range.
2. Worker Control leases subtasks with owner and worker fences.
3. DDL Reorg Worker scans, transforms, sorts, validates, and checkpoints.
4. Raft Ingest Adapter validates and applies output idempotently.
5. Owner verifies all ranges, conflicts, checksums, cleanup obligations, and
   schema version before publication.

Pause stops new leases and checkpoints current work. Cancel either performs a
defined rollback transition or reports that the operation crossed its
documented irreversible boundary.

## Lightning and IMPORT INTO Service

Standalone Lightning and SQL `IMPORT INTO` are adapters over the same Import
Job Service. They differ only in protocol and user-facing lifecycle.

1. Validate source URI, secret reference, table/schema version, key encoding,
   Table Group mapping, duplicate mode, sort mode, checksums, and limits.
2. Persist a versioned import plan before workers read source data.
3. Split source into stable chunks and target fragment/range partitions.
4. Workers decode and encode TiDB-compatible row/index KVs.
5. Local sort writes bounded local runs; global sort writes encrypted,
   checksummed, versioned object-store runs.
6. Merge produces nonoverlapping target ranges with deterministic metadata.
7. Raft Ingest Adapter validates and applies each range with an idempotency
   token.
8. Job Service verifies row/KV counts, checksums, conflicts, schema generation,
   auto-ID state, and cleanup before success.

Progress is acknowledged only after durable checkpoint commit. Resume derives
work from checkpoints and idempotency state, not from object listing alone.

## Worker Lease and Recovery Service

- A claim includes job/subtask version, owner fence, worker fence, lease
  deadline, input/output manifests, limits, and secret references.
- Heartbeats extend only the exact active fence.
- Checkpoints are monotonic, checksummed, and compare-and-set against the
  previous generation.
- Fence loss stops new writes and turns any produced output into uncommitted
  cleanup candidates.
- Reassignment can reuse verified durable runs but never trusts unverified
  local files.
- Worker crash, cancellation, and timeout release admission capacity and leave
  durable cleanup ownership.

## Routing and TiProxy Service

1. PD publishes versioned keyspace/Table Group/fragment/Region/store routing
   and backend health.
2. TiProxy uses the first routable statement or explicit routing value to pick
   the leader CSE coordinator.
3. An active transaction stays sticky to that coordinator even when it later
   touches remote participants.
4. On coordinator loss, TiProxy returns a safe retry or undetermined outcome
   according to request identity and transaction state.
5. TiProxy never blindly replays a mutation. Retry requires an idempotent
   protocol or a client-visible retry decision.

## Diagnostics and Security Service

Every service boundary performs authentication, tenant/keyspace authorization,
resource admission, deadline/cancellation setup, and trace correlation.

Diagnostics exposes:

- bounded transaction participant/protocol/RPC/retry/resolve status;
- plan-cache hit/miss/reject/evict/invalidate and retained-memory status;
- DDL/import job state, progress, throughput, ETA, retries, and generic errors;
- Web3 local lookup/cache/fallback evidence;
- store, Region, peer, queue, CPU, RSS, disk, object, and worker health;
- authorized bounded CPU/profile and diagnostic bundles.

Audit records actor, action, resource identity, decision, time, correlation,
and outcome in append-only storage. Logs and evidence exclude SQL values, keys,
passwords, tokens, source credentials, and PII.

## Shutdown and Upgrade Orchestration

1. Drain TiProxy connections and reject new jobs/transactions.
2. Stop new worker claims and checkpoint or cancel active work within bounds.
3. Resolve definite transactions and retain durable recovery records for
   undetermined outcomes.
4. Flush audit/diagnostic buffers without exposing secrets.
5. Stop online services only after active handles and submitted callbacks reach
   a bounded terminal state.
6. During rolling upgrade, advertise supported durable/wire versions and do
   not schedule work requiring a version unsupported by any necessary owner,
   worker, participant, or rollback target.
