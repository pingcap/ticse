# SPFresh Vector Index Incremental Maintenance via TiKV CDC (Design v1)

Status: Draft (Gate A)

This document specifies how to support **incremental writes** for SPFresh vector
indexes when **TiDB only writes the base table**, and `tikv-worker`
(`components/cloud_worker`) maintains SPFresh by subscribing to TiKV CDC
`ChangeData::EventFeed` over the base table record key range.

The design is intentionally simple:
- Per index, maintain one persistent watermark (`AppliedBaseTs`) and one state
  (`IndexState`).
- Apply CDC events in **global commit_ts order** up to a **global resolved_ts**
  bound, and advance `AppliedBaseTs` **atomically** with the corresponding
  index mutation set, which may be empty once the buffer is fully drained.
- If `old_value` is required but missing, fail fast into `NEEDS_REBUILD` and
  stop incremental apply to avoid silent index divergence.

-------------------------------------------------------------------------------

## 1) Problem Statement

We already have:
- `/vector_load`: bulk-build SPFresh index from a TiDB table snapshot
  (`components/cloud_worker/src/vector_load.rs`).
- `/vector_search`: SPFresh search + base-table lookup
  (`components/cloud_worker/src/vector_search.rs`).
- SPFresh index stored in TiKV under an index prefix
  (`components/spfresh/src/encoding.rs:encode_index_key_prefix`).

But we do **not** have production-grade incremental maintenance when the base
table changes after bulk build.

Goal:
- TiDB **only writes the base table**.
- `tikv-worker` subscribes to **base table record key range**
  `[row_prefix, prefix_next(row_prefix))` using TiKV CDC
  `cdcpb.ChangeData::EventFeed`, requests `kvrpcpb.ExtraOp::ReadOldValue`,
  and applies changes into SPFresh.

Correctness / user-visible contract (must hold):
- Read path only supports `VectorSearchRequest.start_ts = latest` semantics.
  (See `components/spfreshpb/src/vector_search.proto:VectorSearchRequest.start_ts`.)
- Split timestamps on the read path:
  - `index_search_ts = req.start_ts` (latest)
  - `table_lookup_ts = applied_base_ts` (index watermark)
- Strong invariant: the set of vectors that can be returned by SPFresh search
  must correspond to base-table commits `<= applied_base_ts`.
  Otherwise, index candidates can be filtered out by table lookup, and recall
  drops (no second-chance search).

Failure policy (must hold):
- `old_value` is requested but can be missing.
- Default: for update/delete, if `old_value` is missing, the index must enter
  `NEEDS_REBUILD` and incremental apply must stop (fail-fast, observable).

Performance goals:
- `/vector_search` must remain a hot path: avoid extra RPCs and allocations
  beyond what is necessary.
- Incremental apply must have **bounded queues and bounded concurrency** and
  must not hold locks across `.await`.

Non-goals (v1):
- Supporting historical/stale reads for `/vector_search`.
- Making incremental apply “eventually consistent but silent” when required
  information is missing.
- Introducing a new framework or a deep abstraction layer for CDC.

-------------------------------------------------------------------------------

## 2) Terminology

Timestamps below are PD TSO timestamps (`u64`).
The base table and the SPFresh index are both stored in TiKV and use MVCC, but
their commit timelines are different:
- Base table commit_ts: assigned to TiDB transactions.
- Index commit_ts: assigned to `tikv-worker` index-maintenance transactions.

Terms:
- `commit_ts`: CDC row commit timestamp (`cdcpb.Event.Row.commit_ts`).
- `start_ts`: per-row transaction start timestamp (`cdcpb.Event.Row.start_ts`);
  also per-query timestamp in `/vector_search`
  (`spfreshpb.VectorSearchRequest.start_ts`).
- `resolved_ts`: CDC resolved timestamp that guarantees no more events with
  `commit_ts <= resolved_ts` will appear for a region.
  (`cdcpb.ResolvedTs.ts` in `ChangeDataEvent`).
- `segment`: one subscribed key-range slice backed by one TiKV region at a time:
  `(region_id, request_id, intersected_start_key, intersected_end_key)`.
- `ingested_resolved_ts`: per-segment monotonic resolved-ts advanced only after
  all prior Row events have been ingested into the buffer (5.4 stream order
  rule).
- `active segments`: the segment set used for correctness accounting:
  it covers `[row_prefix, prefix_next(row_prefix))` with **no holes**.
  In steady state segments are non-overlapping; during reconfiguration overlap
  is allowed but holes are forbidden (5.4/5.6).
- `global_resolved_ts`: `min(ingested_resolved_ts for all active segments)`.
- `AppliedBaseTs`: **persistent** watermark stored in SPFresh index metadata:
  the maximum base-table `commit_ts` whose effects are applied into the index
  (new index meta item).
- `applied_base_ts`: **runtime** value loaded from `AppliedBaseTs` for a
  specific request / MVCC snapshot.
- `IndexState`: **persistent** index state (new index meta item):
  `BUILDING` / `READY` / `NEEDS_REBUILD`.
- `index_state`: **runtime** value loaded from `IndexState` for a specific
  request / MVCC snapshot.
- `base_snapshot_ts`: the base-table snapshot timestamp used by `/vector_load`
  bulk build. After finalize, `AppliedBaseTs` is set to `base_snapshot_ts`
  and incremental apply starts from there. (New init field.)

-------------------------------------------------------------------------------

## 3) Data Model

### 3.1 Base table row keys and handle_bytes

SPFresh stores leaf keys (`handle_bytes`) as **row-key suffix bytes**. This is
enforced for bulk build in:
- `components/spfresh/src/tikv_row_vector.rs:validate_handle_bytes`
- `components/cloud_worker/src/vector_load.rs:parse_chunk_body`

Row key prefix (ApiV2):
- `components/spfresh/src/tikv_row_vector.rs:encode_table_row_key_prefix`

Given:
- `row_prefix = encode_table_row_key_prefix(keyspace_id, table_id)`
- A full record key is `row_key = row_prefix || handle_bytes`

CDC row events (`cdcpb.Event.Row.key`) carry the **full** key, so incremental
apply must strip `row_prefix` to obtain `handle_bytes`.

Key-range subscribed:
- `[row_prefix, prefix_next(row_prefix))`
  where `prefix_next` is implemented by
  `components/tidb_query_common/src/util.rs:convert_to_prefix_next`.

### 3.2 Base table vector column encoding

Vector column is stored as a TiDB datum `VECTOR_FLOAT32_FLAG` with payload:
`len:u32_le || f32[len] bytes (little-endian)`.

Helpers:
- `components/spfresh/src/tikv_row_vector.rs:extract_vector_payload`
- `components/spfresh/src/tikv_row_vector.rs:decode_vector_payload_owned`

`extract_vector_payload(row_value, vector_column_id)` returns:
- `Ok(None)` if the row is missing or the vector column is missing / nil.
- `Ok(Some(payload_bytes))` for the vector payload (no datum flag).

### 3.3 SPFresh KV layout and metadata

Index prefix:
- `components/spfresh/src/encoding.rs:encode_index_key_prefix`

Partition metadata keys (split across items):
- Key encoding:
  `components/spfresh/src/encoding.rs:encode_partition_meta_item_key`
- Value encoding/decoding:
  `components/spfresh/src/encoding.rs:encode_partition_state_value`,
  `decode_partition_state_value`, `encode_partition_centroid_value`, etc.

Vector keys:
- Leaf vector payloads are quantized; SPFresh never returns leaf vectors in
  search results; base-table lookup is required for exact distances.
  (See `components/spfresh/MAINTAINER_GUIDE.md` section “SearchSet behavior”.)

Index metadata keys:
- `components/spfresh/src/encoding.rs:encode_index_metadata_key`
- Current items:
  - `components/spfresh/src/index_meta.rs:IndexMetaItem::MaxPartitionId`
  - `components/spfresh/src/index_meta.rs:IndexMetaItem::IndexConfig`
  - `components/spfresh/src/kvstore.rs:index_config_key_for_store`,
    `get_index_config_value`, `init_index_config_value`

New v1 incremental metadata (to add):
- `AppliedBaseTs`: `u64` (base-table watermark).
- `IndexState`: `u32` enum: `BUILDING`, `READY`, `NEEDS_REBUILD`.
- `IncrementalOwnerLease`: single-writer ownership lease:
  `{owner_id: bytes, lease_expire_ts: u64}` (9.3).

Encoding for these values should follow existing numeric encoding patterns
(e.g. `components/spfresh/src/kvstore.rs:allocate_partition_id_range` encodes
`u64` using `tikv_util::codec::number::NumberEncoder`).

-------------------------------------------------------------------------------

## 4) Consistency Model (Core)

### 4.1 Why `index_search_ts = latest` and `table_lookup_ts = applied_base_ts`

`/vector_search` is a two-phase algorithm today:
1) Rough candidates from SPFresh (`search_candidates`), then
2) `snapshot.batch_get` base-table rows and exact rerank.

Implementation today uses **one** timestamp (`req.start_ts`) for both index and
table:
- `components/cloud_worker/src/vector_search.rs:VectorSearchManager::execute_inner`
  creates:
  - SPFresh snapshot search at `read_ts = Timestamp::from_version(req.start_ts)`
    (`search_candidates`)
  - Table snapshot at the same `read_ts` (`txn_client.snapshot(read_ts, ...)`)

This must change to:
- `index_search_ts = req.start_ts` (latest, upper-bound semantics)
- `table_lookup_ts = applied_base_ts` (watermark)

Rationale:
- SPFresh leaf payloads are approximate and may contain dangling references.
  The truth source for exact vector and projection is the base-table row value
  at `table_lookup_ts`.
- We cannot look up the table at `req.start_ts` if the index is not guaranteed
  to reflect base-table commits up to `req.start_ts`.
- Using `applied_base_ts` explicitly ties correctness to a single observable
  watermark that incremental apply advances.

ASCII diagram (timestamp visibility across worker commits):

```
PD TSO (u64) ------------------------------------------------------------->

worker txn commits:
  T=1000: commit(index updates for base <= 100, AppliedBaseTs=100)
              |
              |  query start_ts = 1005  (index_search_ts)
              v
        index snapshot @1005 sees AppliedBaseTs=100 and index(base<=100)
        table snapshot @AppliedBaseTs=100 reads base table(base<=100)

  T=1010: commit(index updates for base <= 110, AppliedBaseTs=110)
        (not visible to the query at start_ts=1005)
```

### 4.2 The “index not ahead of applied_base_ts” invariant

Invariant:
For any `vector_search` request:

```
SearchableIndexVectors(req.start_ts)  ==  BaseTableVectors(applied_base_ts)
```

More precisely:
- Any vector that can be returned by SPFresh candidate generation at
  `index_search_ts = req.start_ts` must correspond to a base-table commit
  `<= applied_base_ts` for that row key.

Why this matters (minimal failure mode):
- If the index includes vectors from commits `> applied_base_ts`, SPFresh
  candidate generation may return “future” candidates.
- Table lookup at `applied_base_ts` filters them out (row missing or old value),
  leaving fewer valid candidates.
- The request does not rerun SPFresh search, so recall drops.

### 4.3 How to guarantee the invariant: atomic apply + watermark

Per index, incremental apply must advance `AppliedBaseTs` only when:
1) All row changes for a **continuous commit_ts prefix** ending at `target_ts`
   are applied into the index (no skipping, no splitting a commit_ts), and
2) The index + `AppliedBaseTs` become visible **atomically**.

Mechanism:
- Apply changes in a TiKV transaction that:
  - mutates SPFresh index keys (insert/delete) for the prefix up to `target_ts`
  - writes index meta `AppliedBaseTs = target_ts`
  - (optionally) writes `IndexState = READY` if still ready
- Commit once.

Readers:
- `/vector_search` reads `AppliedBaseTs` at `index_search_ts` (same MVCC
  snapshot as SPFresh search). Therefore it sees either:
  - both the index mutations and the advanced watermark, or
  - neither (older consistent state)
  This meta read must be done inside the same MVCC snapshot (no process-local
  caching substitute), otherwise atomicity is lost.

### 4.4 `start_ts = latest` boundary and error strategy

We only support `/vector_search` with **latest** semantics.
We do not support historical reads because SPFresh index MVCC history is not
guaranteed to be retained for long windows (index keys are GC-ed like other
TiKV keys).

The worker cannot *prove* a request is “latest” without a per-request PD RPC.
Instead, v1 enforces a **staleness bound** as a guardrail.

Server-side policy (v1):
- Compute request age by physical time extracted from TSO:
  `txn_types::TimeStamp::physical()` (`components/txn_types/src/timestamp.rs`).
- Reject requests that are older than a configurable threshold:
  `vector_search.max_start_ts_age_ms`.
  This is a guardrail (not a proof) and must be seconds-scale.
- Return `400 BAD_REQUEST` with a clear message:
  `"historical start_ts is not supported; use latest start_ts"`.

Notes:
- Clock skew and client-side delay can cause false rejects. Clients should
  retry with a fresh `start_ts` (new PD TSO).
- This avoids adding a PD RPC to the `/vector_search` hot path.

In addition, reject requests when:
- `IndexState != READY`:
  - `BUILDING`: `409 CONFLICT` ("index building; finalize not completed")
  - `NEEDS_REBUILD`: `409 CONFLICT` ("index needs rebuild; run rebuild")
- `AppliedBaseTs` is missing: return `404 NOT_FOUND` (index not initialized).

-------------------------------------------------------------------------------

## 5) CDC Subscription Model

### 5.1 Protocol and fields

Proto definitions (pinned by `Cargo.lock` kvproto revision
`ce377754b2fde678...`):
- `~/.cargo/git/checkouts/kvproto-*/ce37775/proto/cdcpb.proto`
  - `service ChangeData`
  - `rpc EventFeed(stream ChangeDataRequest) returns (stream ChangeDataEvent)`
  - `message Event.Row { ... bytes old_value = 7; ... }`
- `~/.cargo/git/checkouts/kvproto-*/ce37775/proto/kvrpcpb.proto`
  - `enum ExtraOp { ... ReadOldValue = 1; }`

Subscription request per region:
- `ChangeDataRequest.region_id` + `region_epoch` (region identity)
- `checkpoint_ts`: start from this base commit watermark
- `start_key`, `end_key`: intersected range within the region:
  `range ∩ [row_prefix, prefix_next(row_prefix))`
- `request_id`: unique identifier per region subscription
- `extra_op = ExtraOp::ReadOldValue`
- `kv_api = TiDB` (default 0)

TiKV CDC wires `start_key/end_key` into the per-downstream observed range:
- `components/cdc/src/service.rs:Service::handle_register`

### 5.2 Key-range -> regions coverage

Use PD to cover `[row_prefix, prefix_next(row_prefix))`:
- `components/pd_client/src/client.rs:scan_regions`
- `components/pd_client/src/client.rs:get_region_info` for leader/store info

Algorithm:
1) `start = row_prefix`, `end = prefix_next(row_prefix)`
2) Loop:
   - `regions = pd.scan_regions(start, end, limit)`
   - For each region, compute `intersect_start/end`.
   - Advance `start = region.end_key` until `start >= end`.

### 5.3 Connecting to leader store

CDC EventFeed is served by TiKV stores; requests must go to the **region
leader**.
On `not_leader` errors, resolve the new leader and retry.

Existing pattern for resolving store address and building grpcio channels:
- `components/cloud_worker/src/remote_cop.rs:CopService::resolve_store_addr`
- `components/cloud_worker/src/remote_cop.rs:CopService::get_client`
  (via `pd.get_store` and `pd.get_security_mgr()`).

### 5.4 Resolved-ts composition

Per segment subscription, we track a monotonic **ingested** resolved-ts
(`ingested_resolved_ts`).
Each subscription is scoped to one **range segment**:
`segment = (region_id, request_id, intersected_start_key, intersected_end_key)`.

Definition: `active segments` (coverage)
- The subscription manager must maintain a set of segments whose ranges form a
  complete **no-hole coverage** of `[row_prefix, prefix_next(row_prefix))`.
- In steady state, segments should be non-overlapping.
- During region topology reconfiguration, temporary overlap is allowed, but
  **holes are forbidden**. Overlap duplicates are handled by dedup (5.5/6.2).
- A segment remains “active” while reconnecting or being reconfigured due to
  region topology changes (split/merge/epoch mismatch). It must not be removed
  from the active set until a replacement segment that covers the same range is
  installed.

Global resolved bound for the whole table range:

```
global_resolved_ts = min(ingested_resolved_ts for all active segments)
```

Stream processing order rule (hard requirement):
- CDC delivers a total order of `ChangeDataEvent` messages per gRPC stream.
  (Proto note: events and resolved-ts do not appear simultaneously in one
  message: `~/.cargo/git/checkouts/kvproto-*/ce37775/proto/cdcpb.proto:ChangeDataEvent`.)
- For a given segment stream, the receiver must process messages in-order and
  must enforce:
  1) first ingest all Row events into the buffer, then
  2) advance `ingested_resolved_ts` when processing a `ResolvedTs` message.
- A `ResolvedTs` update must not “bypass” the buffer critical section and
  become visible to the applier before the corresponding Row events are visible
  in the buffer. Otherwise the applier can observe an incomplete commit_ts
  group and violate 6.3 (“do not split a commit_ts”).

Implementation note:
- If Row events and ResolvedTs updates are handled in different tasks/channels,
  the implementation must introduce `ingested_resolved_ts` (as defined above)
  and compute `global_resolved_ts` only from `ingested_resolved_ts` (not from
  a “seen from stream” resolved-ts).

Health rule (correctness-critical):
- If any active segment is unhealthy (stream error / reconnect in progress /
  region topology reconfiguration in progress), its **effective**
  `ingested_resolved_ts` must be treated as `AppliedBaseTs`.
  This prevents `global_resolved_ts` from advancing while any sub-range is not
  known-good.

Operational implication:
- This rule can stall `global_resolved_ts` at `AppliedBaseTs`. If the unhealthy
  condition persists and the bounded buffer approaches its hard limit, fail fast
  into `NEEDS_REBUILD` (6.4) rather than allowing unbounded memory growth or
  silently advancing.

Rationale:
- `global_resolved_ts` is the largest timestamp such that we can prove no more
  events with `commit_ts <= global_resolved_ts` will arrive for any region in
  the covered range.

This mirrors the resolved-ts “min across delegates” mental model described in:
- `components/replication_worker/MAINTAINER_GUIDE.md` (resolved-ts computation)
and is consistent with TiKV CDC emitting resolved-ts per `(conn_id, request_id)`
with a region list:
- `components/cdc/src/endpoint.rs:Advance::emit_resolved_ts`
and with the proto note that events and resolved-ts do not appear together:
- `~/.cargo/git/checkouts/kvproto-*/ce37775/proto/cdcpb.proto:ChangeDataEvent`

### 5.5 Duplicate / out-of-order risks

Across regions:
- Events arrive on different streams; ordering is not global.

Within a region:
- Retries and reconnects can produce duplicates (client restarts from a
  `checkpoint_ts`).
- Region topology reconfiguration can temporarily create overlapping
  subscriptions, producing duplicates with `commit_ts > AppliedBaseTs`.

Therefore:
- Incremental apply must apply in **global commit_ts total order** up to
  `global_resolved_ts`.
- Idempotency is enforced by **two layers**:
  1) Ingest filter: drop any event with `commit_ts <= AppliedBaseTs`.
  2) Buffer dedup: dedup by `(commit_ts, row.key)` for `commit_ts > AppliedBaseTs`.
     If the same `(commit_ts, row.key)` arrives with different payload fields,
     treat it as an unrecoverable inconsistency and transition to
     `NEEDS_REBUILD` (reason=`duplicate_event_mismatch`).

Mismatch definition (compare only CDC payload):
- Compare exactly these fields from `cdcpb.Event.Row`:
  `{commit_ts, op_type, key, value, old_value}`.
- Do not include any local bookkeeping fields (e.g. `request_id`, stream id,
  retry counters) in the mismatch decision.

### 5.6 Region topology changes (split/merge/epoch mismatch)

Region topology changes can break a previously correct coverage set.
If we keep advancing `global_resolved_ts` while any sub-range is missing from
subscription coverage, we can advance `AppliedBaseTs` past unseen commits and
silently lose recall.

Coverage invariant (hard requirement):
- The subscription manager must maintain segments that cover the full subscribed
  range `[row_prefix, prefix_next(row_prefix))` with **no holes**.

Error signals (TiKV CDC):
- `cdcpb.Error.not_leader` (`errorpb.NotLeader`): leader changed, retry on the
  new leader.
- `cdcpb.Error.epoch_not_match` (`errorpb.EpochNotMatch`): region split/merge or
  epoch advanced; the request is stale.
- `cdcpb.Error.region_not_found` (`errorpb.RegionNotFound`): region removed.
  (All defined in `~/.cargo/git/checkouts/kvproto-*/ce37775/proto/cdcpb.proto`
  and `~/.cargo/git/checkouts/kvproto-*/ce37775/proto/errorpb.proto`.)

Reconfiguration algorithm (v1, simple and safe):
1) Identify the affected segment range:
   `range = [intersected_start_key, intersected_end_key)`.
2) Mark the affected range as unhealthy (so its effective
   `ingested_resolved_ts` becomes `AppliedBaseTs`; see 5.4).
3) Re-scan PD for that range and compute a replacement segment set:
   - `components/pd_client/src/client.rs:scan_regions`
4) Install the new segment(s) first (allow overlap), and register them with:
   - `checkpoint_ts = AppliedBaseTs`
   - unique `request_id` per new segment
5) Only after all new segments are registered and healthy, deregister the old
   segment(s).

This sequencing is required to avoid holes. Temporary overlap is acceptable and
is handled by the dedup rules (5.5/6.2).

Correctness rule during reconfiguration:
- Until PD re-scan completes and all replacement segments are registered and
  healthy, they still count as **active** with effective `ingested_resolved_ts`
  `= AppliedBaseTs`, so `global_resolved_ts` is not allowed to advance.

Failure handling:
- If repeated reconfiguration loops persist (or PD scan fails) long enough that
  the bounded buffer approaches its hard limit, transition to `NEEDS_REBUILD`
  (reason=`region_reconfiguration_stuck`) to avoid unbounded memory growth and
  silent divergence.

-------------------------------------------------------------------------------

## 6) Incremental Apply Pipeline

### 6.1 Overview

Per index, run one background pipeline:

```
PD scan regions  ->  per-store EventFeed streams  ->  event buffer (bounded)
                                                      |
                                                      v
                                          apply loop: commit_ts order
                                               |
                                               v
                        TiKV txn: (index mutations + AppliedBaseTs update)
```

ASCII diagram (event flow):

```
                +------------------+
                |      TiDB        |
                | base table writes|
                +---------+--------+
                          |
                          v
   +------------------------------+         +------------------------------+
   |   TiKV store (CDC service)   |  ...    |   TiKV store (CDC service)   |
   | ChangeData::EventFeed        |         | ChangeData::EventFeed        |
   +--------------+---------------+         +--------------+---------------+
                  |                                     |
                  v                                     v
        +------------------+                   +------------------+
        | tikv-worker CDC  |                   | tikv-worker CDC  |
        | stream per store |                   | stream per store |
        +---------+--------+                   +---------+--------+
                  \_____________________________________/
                                  |
                                  v
                      +----------------------+
                      |  bounded event buffer|
                      |  (commit_ts keyed)   |
                      +----------+-----------+
                                 |
                                 v
                      +----------------------+
                      |  applier (1 per index|
                      |  commit_ts total ord)|
                      +----------+-----------+
                                 |
                                 v
                      +----------------------+
                      |  TiKV txns writing   |
                      |  SPFresh index keys  |
                      |  + AppliedBaseTs     |
                      +----------------------+
```

### 6.2 Buffering and total order apply

Buffer structure (simple, deterministic):
- First filter at ingest: drop any event with `commit_ts <= AppliedBaseTs`.
- `BTreeMap<commit_ts, PerCommitChanges>` (or equivalent ordered map)
  where `PerCommitChanges` is a per-commit_ts **dedup map** keyed by row key:
  `PerCommitChanges = HashMap<row.key, RowChange>` (or `BTreeMap`).
  Dedup rule:
  - if the same `(commit_ts, row.key)` arrives multiple times, require identical
    CDC payload `{op_type, value, old_value}` (5.5); otherwise `NEEDS_REBUILD`.
  Oversize early detection:
  - While aggregating changes per `commit_ts`, track per-commit row count / bytes.
    If a single commit_ts exceeds the configured single-commit budget, fail fast
    immediately (no further buffering):
    `IndexState -> NEEDS_REBUILD` (reason=`commit_ts_batch_too_large`) and stop
    streams.
- Each `RowChange` carries:
  - `commit_ts`
  - `op_type` (PUT/DELETE)
  - `handle_bytes` (suffix)
  - `new_row_value` (optional bytes)
  - `old_row_value` (optional bytes)

Apply rule:
- Let `safe_ts = global_resolved_ts` (5.4: min of **ingested** resolved-ts).
- Apply buffered changes in increasing `commit_ts` order while
  `commit_ts <= safe_ts`.
- Due to the stream ingestion order rule (5.4), `commit_ts <= safe_ts` also
  implies: for every active segment, all Row events with `commit_ts <= safe_ts`
  have already been ingested into the buffer. This is the precondition that
  makes “do not split a commit_ts” implementable (6.3).
- `AppliedBaseTs` advances only to the last fully applied commit_ts, or to
  `safe_ts` when the buffer is empty and `safe_ts > AppliedBaseTs`, and only
  when the corresponding mutation set + `AppliedBaseTs` update commit
  atomically (6.3).

Why we need global order (minimal counterexample):

```
Region R1 emits: PUT(key=A, commit_ts=20)
Region R2 emits: PUT(key=B, commit_ts=10)
If we apply commit_ts=20 first and advance AppliedBaseTs=20,
then the index is missing B@10 but claims AppliedBaseTs=20.
Search at AppliedBaseTs=20 can miss B, breaking recall.
```

### 6.3 Transaction boundaries

Batching goal:
- Reduce TiKV txn overhead while keeping memory bounded and retry behavior
  simple.

Hard constraints (correctness-critical):
- **Continuous prefix only**: the batch must start from the smallest buffered
  `commit_ts > AppliedBaseTs` and include only an increasing prefix.
  It is forbidden to “skip” a smaller `commit_ts` and still advance
  `AppliedBaseTs` past it.
- **Do not split a commit_ts**: all `RowChange`s for the same `commit_ts` must
  be applied in the same TiKV transaction as the `AppliedBaseTs` advancement to
  that `commit_ts`. Committing a txn that applies only part of a commit_ts would
  either:
  - advance `AppliedBaseTs` incorrectly (silent missing rows), or
  - leave the index ahead of the watermark (violates 4.2).

Minimal counterexample (partial commit_ts apply is catastrophic):

```
commit_ts=10 contains changes for keys A and B.

Case 1: apply only A, but write AppliedBaseTs=10
  -> index is missing B@10 but claims AppliedBaseTs=10 (silent recall drop).

Case 2: apply only A, but keep AppliedBaseTs=9
  -> index already reflects A@10 while watermark is 9 (violates 4.2 contract).
```

Oversize commit_ts handling (v1, fail-fast):
- If the *smallest* pending commit_ts has more rows/bytes than a single apply
  transaction budget, transition to `NEEDS_REBUILD` and stop incremental apply
  (reason=`commit_ts_batch_too_large`).

Per apply transaction (safe algorithm):
1) Let `safe_ts = global_resolved_ts`. Only consider buffered commit_ts with
   `commit_ts <= safe_ts`.
2) Build a batch as a **commit_ts prefix**:
   - iterate commit_ts in increasing order starting from the smallest
     `commit_ts > AppliedBaseTs`
   - add the full `PerCommitChanges` for each commit_ts
   - stop before exceeding configured txn limits (records/bytes/commit_ts_count)
3) Let `new_applied_ts` be the last commit_ts included in the batch.
4) Execute **one** TiKV transaction that:
   - verifies + renews `IncrementalOwnerLease` (9.3)
   - applies SPFresh mutations for all included `RowChange`s
   - writes index meta `AppliedBaseTs = new_applied_ts`
   - commits once

Only after the txn commits:
- remove applied commit_ts groups from the buffer
- advance in-memory `applied_base_ts` to `new_applied_ts`

Implementation pattern to reuse:
- Bulk load uses `KvStore::run_transaction` and `Index::batch_insert`:
  `components/cloud_worker/src/vector_load.rs:ingest_one_batch_with_retries`.

New requirement:
- The applier must be able to write `AppliedBaseTs` in the **same txn** as
  SPFresh mutations.
  This likely requires extending `components/spfresh/src/txn.rs:trait Txn`
  (and `components/spfresh/src/kvtxn.rs` implementation) with minimal metadata
  get/put helpers for index meta items.

### 6.4 Backpressure (bounded queues and concurrency)

Per-index bounds:
- `max_buffered_events`
- `max_buffered_bytes`

Global bounds:
- Semaphore for number of concurrent incremental appliers across all indexes.
- Per-keyspace semaphore (reuse worker limiter pattern) to avoid tenant
  starvation.

Backpressure strategy:
- When buffer is near full: stop polling EventFeed streams (natural gRPC flow
  control) until the applier drains.
- All producer -> buffer channels must be **bounded**. In particular, each
  per-store (or per-stream) CDC receiver task must send into a bounded channel
  whose capacity is accounted for in `max_buffered_bytes/events` (no “hidden”
  unbounded queues).
- When buffer exceeds hard limit (bug or unexpected traffic burst):
  - Set `IndexState = NEEDS_REBUILD`
  - Stop the subscription and applier
  - Emit a high-severity log + metric

This is fail-fast and prevents unbounded memory growth.

Locking rule:
- Do not hold Rust `Mutex` guards across `.await`. Copy/clone needed small
  fields out of locks before awaiting.

-------------------------------------------------------------------------------

## 7) old_value Strategy

Contract (correctness-critical):
- For UPDATE and DELETE changes, `cdcpb.Event.Row.old_value` must reflect the
  base-table row value at **`commit_ts - 1`** (TiCDC semantics).
- If an operation requires `old_value` but the payload is missing, incremental
  apply must fail fast into `IndexState = NEEDS_REBUILD` and stop (no fallback
  reads in v1).

### 7.1 Requesting old_value

Set `ChangeDataRequest.extra_op = kvrpcpb.ExtraOp.ReadOldValue`
(`kvrpcpb.proto:ExtraOp.ReadOldValue`).

Row format:
- `cdcpb.Event.Row` includes `key`, `value`, `old_value`, `op_type`.
  (`cdcpb.proto:Event.Row`).

Server-side old_value implementation (TiKV CDC):
- Snapshot is created at apply flush time:
  `components/cdc/src/observer.rs:CdcObserver::on_flush_applied_cmd_batch`
  (“Create a snapshot here for preventing the old value was GC-ed.”).
- Old value is read from snapshot at `query_ts - 1`:
  `components/cdc/src/old_value.rs:get_old_value` calls
  `get_value_from_kvengine(..., query_ts.into_inner() - 1, ...)`.

Correctness gate (must fix before Gate B):
- `components/cdc/src/delegate.rs:sink_txn_put` currently sets
  `read_old_ts = TimeStamp::from(commit_ts).prev()`, so the effective read is
  `commit_ts - 2` (due to the extra `- 1` in `get_old_value`).
  Incremental index maintenance assumes TiCDC semantics (`commit_ts - 1`), so
  this must be reconciled (fix delegate to pass `commit_ts`, or adjust
  `get_old_value`). This is correctness-critical for back-to-back updates on
  the same key.

### 7.2 Applying PUT / DELETE

For each CDC row event within `[row_prefix, prefix_next(row_prefix))`:
1) Extract `handle_bytes` by stripping `row_prefix` from `row.key`.
2) Extract vector payload from `row.value` (PUT) and `row.old_value` (when
   needed) using:
   `components/spfresh/src/tikv_row_vector.rs:extract_vector_payload`
3) Convert payload to `Vec<f32>` only when we need to call SPFresh insert/delete.

Dedup precondition:
- Apply is defined after buffer dedup (5.5/6.2), i.e. we apply at most one
  `RowChange` per `(commit_ts, row.key)`.

Rules:
- PUT:
  - Derive `old_vec` from `row.old_value` and `new_vec` from `row.value`.
  - If `old_vec` exists: delete it first via
    `components/spfresh/src/index.rs:Index::delete`.
  - If `new_vec` exists: insert it via
    `components/spfresh/src/index.rs:Index::batch_insert` (batched).
  - If we need to delete `old_vec` but cannot extract/decode it (missing
    `old_value` payload): `NEEDS_REBUILD` (reason=`old_value_missing`).
- DELETE:
  - Requires old vector value to delete from SPFresh (`Index::delete` requires
    `VectorRef`).
  - If `old_value` missing / cannot decode: `NEEDS_REBUILD`
    (reason=`old_value_missing`).

Delete return value handling:
- `Index::delete` can return `false` (“not found”), leaving dangling references
  (`components/spfresh/src/index.rs:Index::delete` docs; also see
  `components/spfresh/MAINTAINER_GUIDE.md` “Delete is best effort”).
- After dedup, a `delete == false` indicates we cannot prove the index matches
  the base table at `AppliedBaseTs` (ghost vectors can cause recall drop).
  v1 treats this as unrecoverable and transitions to `NEEDS_REBUILD`
  (reason=`spfresh_delete_miss`).

Why we stop on missing old_value:
- `Index::delete` can return `false` (not found), leaving dangling references
  (`components/spfresh/src/index.rs:Index::delete` docs).
- If we silently skip deletes/updates due to missing old_value, the index can
  accumulate dangling vectors and performance degrades (scan blowup).

### 7.3 Transition to NEEDS_REBUILD

When triggering rebuild:
- Persist `IndexState = NEEDS_REBUILD` (index meta).
- Stop the CDC subscription and applier for that index.
- Expose observable signals:
  - metric counter with bounded `reason` label (enum defined in 10.1).
  - error log including keyspace/table/index ids, commit_ts, and op_type.

`/vector_search` must reject (409) when state is `NEEDS_REBUILD`.

-------------------------------------------------------------------------------

## 8) GC safepoint risk

### 8.1 Symptoms

If `applied_base_ts` falls behind GC safepoint far enough:
- CDC incremental scan (or catch-up after downtime) cannot read `old_value`.
- `old_value` becomes empty for updates/deletes; the index must enter
  `NEEDS_REBUILD`.

### 8.2 Detection

Detection signals (per index):
- `applied_base_ts` and its lag to “now” (physical ms diff).
- PD keyspace GC safe point (cached or queried):
  `components/pd_client/src/lib.rs:watch_gc_safepoint_v2` +
  `get_keyspace_gc_safepoint_v2_cache`.
- Condition:
  - If `gc_safe_point > applied_base_ts`, then catch-up reads at
    `commit_ts - 1` for early commits after `applied_base_ts` may be below
    safepoint and are not guaranteed; treat as `NEEDS_REBUILD`.

### 8.3 Disposition

On detecting `gc_safe_point > applied_base_ts`:
- Transition to `NEEDS_REBUILD`.
- Stop incremental apply.
- Surface a clear error message indicating “GC safepoint passed applied_base_ts”.

### 8.4 Service GC safepoint maintenance

To reduce rebuild frequency during temporary lag:
- Maintain a PD **keyspace service GC safe point** for the index keyspace:
  - `components/pd_client/src/client.rs:update_keyspace_service_safe_point`
  - (or `update_service_safe_point` if keyspace-level is unavailable)
- Refresh only while:
  - `IndexState == READY`, and
  - the worker currently holds `IncrementalOwnerLease` for this index
    (`is_owner`, 9.3).
  This prevents non-owners from pinning GC after losing the lease.
- On `owner_lease_lost`, the worker must stop refreshing service safe points
  immediately (in addition to stopping the CDC subscription/applier).
- Set requested safe point to `applied_base_ts` with a TTL, refreshed
  periodically (e.g. every TTL/3).
  Operational constraint:
  - The service safe point TTL should be on the same order of magnitude as
    `max_service_safe_point_lag_seconds` so that once refresh stops (e.g.
    `NEEDS_REBUILD`), GC is released within a predictable time window.

GC budget (hard upper bound):
- Refreshing a service safe point can block GC and cause disk growth if apply
  stalls.
- Introduce `max_service_safe_point_lag_seconds` (config) as the maximum
  tolerated lag between “now” and `applied_base_ts` (use TSO physical diff).
- If lag exceeds the budget:
  - stop refreshing the service safe point (let TTL expire),
  - continue incremental apply using lagged-but-self-consistent snapshot reads,
    and surface the lag via metrics/debug status,
  - only transition to `NEEDS_REBUILD` once old-value safety is actually lost
    (for example, PD rejects the service-safe-point refresh as unsafe or the GC
    safe point overtakes `applied_base_ts`).

Failure handling:
- If PD returns `UnsafeServiceGcSafePoint` (min safe point already higher),
  we cannot protect old_value anymore; transition to `NEEDS_REBUILD`.
- Once `IndexState = NEEDS_REBUILD`, stop refreshing service safe points (do not
  pin GC while waiting for rebuild).

-------------------------------------------------------------------------------

## 9) Index Lifecycle

### 9.1 Bulk build: `/vector_load`

Required changes:
- `/vector_load` init request (JSON) adds `base_snapshot_ts`.
  (`components/cloud_worker/src/vector_load.rs:InitTaskRequest`)
- On `init`:
  - Persist `IndexState = BUILDING` (index not queryable yet).
- On `finalize`:
  - Persist `AppliedBaseTs = base_snapshot_ts`
  - Persist `IndexState = READY`
  - Start CDC incremental subscription from `checkpoint_ts = base_snapshot_ts`

Operational barrier:
- `finalize` is the visibility barrier: before finalize completes, the index is
  not considered queryable (BUILDING); `/vector_search` must reject (409).

### 9.2 Incremental running

Steady state:
- Exactly one active incremental maintainer holds the owner lease (9.3).
- CDC subscription active
- Applier advances `AppliedBaseTs` monotonically
- `/vector_search` uses:
  - SPFresh search at `req.start_ts`
  - Table lookup at `AppliedBaseTs`

### 9.3 Single-writer ownership (owner lease)

Correctness requires a single incremental writer per index.
If two workers apply concurrently, they can interleave SPFresh mutations and
`AppliedBaseTs` updates and violate the 4.2 contract (either watermark advances
past missing events or the index becomes ahead of the watermark).

Mechanism (v1, simple owner lease in index metadata):
- Persist `IncrementalOwnerLease` as an index meta item:
  `{owner_id: bytes, lease_expire_ts: u64}`.
- `lease_expire_ts` is a PD TSO (`u64`), so it can be compared using
  `txn_types::TimeStamp::{physical, compose}` (`components/txn_types/src/timestamp.rs`).
- `owner_id` should be a stable worker instance identifier, e.g. Kubernetes
  `HOSTNAME` (pod name) plus a process-unique suffix.
  (`components/cloud_worker/src/lib.rs:run_prometheus_push` already reads `HOSTNAME`.)

Lease acquisition:
1) Before starting the CDC subscription, attempt to acquire the lease.
2) Read `IncrementalOwnerLease`:
   - if missing or expired (`now_ts > lease_expire_ts`), try to acquire by
     writing a new lease in a TiKV transaction.
   - if held by another owner and not expired, do not start the pipeline.
3) Use `now_ts = ctx.pd.get_tso().await` to evaluate expiration and to choose
   a new expiration:
   `lease_expire_ts = TimeStamp::compose(now_ts.physical() + ttl_ms, 0)`.
   (`ctx.pd.get_tso()` is already used in `components/cloud_worker/src/txn_chunk.rs`.)

Lease enforcement (hard requirement):
- Every apply transaction (6.3) must:
  1) read and verify the lease is owned by `owner_id` and not expired, then
  2) write a renewed lease (extend `lease_expire_ts`), and
  3) apply index mutations + write `AppliedBaseTs`,
  all in the **same TiKV transaction**.
- If the lease check fails or the lease key write conflicts, the worker must:
  - stop the CDC subscription and applier immediately,
  - stop service safe point refresh immediately (8.4),
  - emit a clear error log and metric (reason=`owner_lease_lost`).

Lease heartbeat / idle renewal (operability requirement):
- If there are no safe-to-apply batches for a long time (no apply txns),
  renewing only inside apply txns can let the lease expire naturally and cause
  avoidable ownership churn (duplicate subscriptions, extra buffering).
- While the pipeline is running and the worker is owner, run a periodic
  heartbeat every `ttl/3`:
  - execute a lightweight TiKV transaction that only verifies ownership and
    updates `IncrementalOwnerLease.lease_expire_ts` (no index mutations).
- If the heartbeat fails (lease lost or write conflict), treat as
  `owner_lease_lost` and immediately stop:
  - CDC subscription streams,
  - the applier,
  - service safe point refresh (8.4),
  and drop buffered events.

This prevents concurrent writers from committing partial or out-of-order index
updates even if multiple workers are misconfigured to start the same pipeline.

### 9.4 Restart recovery

Persistent state is in TiKV (index meta keys), so recovery is:
- On first use (vector_search or vector_load finalize), load:
  - `IndexConfig` (already required for index open)
  - `AppliedBaseTs`
  - `IndexState`
  - `IncrementalOwnerLease` (9.3)
- If `IndexState == READY`, attempt to acquire the owner lease (9.3) and only
  start the CDC subscription from `AppliedBaseTs` if the lease is held.
- If `IndexState == BUILDING`, do not start subscription and reject
  `/vector_search` (index not finalized).
- If `IndexState == NEEDS_REBUILD`, do not start subscription and reject
  `/vector_search`.

This avoids needing a global “index registry” scan on worker start.

-------------------------------------------------------------------------------

## 10) Observability

Metrics (suggested, bounded cardinality):
- `tikv_worker_spfresh_incremental_applied_base_ts` (gauge, labels:
  keyspace_id/table_id/index_id)
- `tikv_worker_spfresh_incremental_global_resolved_ts` (gauge)
- `tikv_worker_spfresh_incremental_lag_seconds` (gauge)
- `tikv_worker_spfresh_incremental_buffered_events` / `buffered_bytes` (gauge)
- `tikv_worker_spfresh_incremental_apply_txn_seconds` (histogram)
- `tikv_worker_spfresh_incremental_apply_events_total` (counter, labels:
  op_type)
- `tikv_worker_spfresh_incremental_errors_total` (counter, labels: reason; see 10.1)
- `tikv_worker_spfresh_incremental_state` (gauge enum or per-state counters)

Vector-search hot path observability:
- The extra meta read (`AppliedBaseTs` / `IndexState`) must be observable in the
  existing `/vector_search` stage breakdown metric:
  `components/cloud_worker/src/metrics.rs:SPFRESH_SEARCH_STAGE_MICROS`.
  Require a dedicated stage label (e.g. `stage="meta_get"`) for both count and
  latency tracking.

### 10.1 `reason` label enum (single source of truth)

The `reason` label in `tikv_worker_spfresh_incremental_errors_total` must be
bounded and must follow this enum:

| reason | Trigger | Action |
| --- | --- | --- |
| `old_value_missing` | UPDATE/DELETE needs `old_value` but payload missing / decode fails | `IndexState -> NEEDS_REBUILD`, stop incremental |
| `duplicate_event_mismatch` | Same `(commit_ts, key)` observed with different `{op_type,value,old_value}` | `IndexState -> NEEDS_REBUILD`, stop incremental |
| `commit_ts_batch_too_large` | A single `commit_ts` exceeds single-commit budget | `IndexState -> NEEDS_REBUILD`, stop incremental |
| `spfresh_delete_miss` | `Index::delete` returns false after dedup | `IndexState -> NEEDS_REBUILD`, stop incremental |
| `region_reconfiguration_stuck` | Topology change recovery cannot converge before buffer hard limit | `IndexState -> NEEDS_REBUILD`, stop incremental |
| `gc_safepoint_passed` | PD GC safe point advanced past `applied_base_ts` | `IndexState -> NEEDS_REBUILD`, stop incremental |
| `buffer_overflow` | Buffered events/bytes exceed hard limit | `IndexState -> NEEDS_REBUILD`, stop incremental |
| `cdc_stream_error` | CDC stream error / reconnect loop observed | Mark affected segment unhealthy; reconnect/reconfigure; may escalate to `region_reconfiguration_stuck`. Counting rule: increment on segment state transition (healthy -> unhealthy) and rate-limit further increments per segment (e.g. at most once per minute), not per retry tick. |
| `owner_lease_lost` | Owner lease check fails / heartbeat fails / conflicts while renewing | Stop pipeline: stop CDC subscription streams, stop applier, stop safe point refresh (8.4), and drop buffer. No `NEEDS_REBUILD`. |

Logs:
- State transitions (`READY -> NEEDS_REBUILD`) must log:
  - index identity (keyspace/table/index)
  - last `AppliedBaseTs`
  - reason + representative key/commit_ts

Debug endpoint:
- Add an HTTP debug endpoint returning current incremental status for an index:
  - state, applied_base_ts, global_resolved_ts, region count, buffer stats,
    last error.
  - owner lease summary: `is_owner`, `lease_expire_ts` (and the current owner id
    only in debug output, not in metrics).
  Keep output JSON and avoid huge payloads.

-------------------------------------------------------------------------------

## 11) Definition of Done + Rollout Checklist

Definition of Done (Gate B+):
- Correctness:
  - `AppliedBaseTs` + `IndexState` meta exists.
  - `IncrementalOwnerLease` exists and enforces single-writer apply:
    - only the lease owner can commit apply txns that mutate the index or
      advance `AppliedBaseTs`
    - losing the lease stops the pipeline and safe point refresh
      (reason=`owner_lease_lost`)
  - `AppliedBaseTs` advancement obeys **prefix completeness**:
    - only advance a continuous commit_ts prefix (no skipping smaller commit_ts)
    - do not split a single commit_ts across transactions
    - `AppliedBaseTs` is written atomically with the corresponding index
      mutations in the same TiKV transaction
  - `global_resolved_ts` is computed from **ingested** resolved-ts only (5.4),
    so `commit_ts <= global_resolved_ts` implies all corresponding Row events are
    already in the buffer.
  - `/vector_search` uses `index_search_ts=req.start_ts` and
    `table_lookup_ts=AppliedBaseTs`.
  - `/vector_search` reads `AppliedBaseTs` / `IndexState` in the same MVCC
    snapshot as SPFresh search (no process-local cache substitute).
  - `IndexState=NEEDS_REBUILD` stops incremental apply and causes
    `/vector_search` to return a clear error.
  - Cross-region out-of-order is handled via buffering + global commit_ts total
    order apply.
  - Duplicates are handled by `(commit_ts, row.key)` dedup; mismatched duplicates
    force `NEEDS_REBUILD`.
  - `old_value` contract holds: `row.old_value` reflects state at `commit_ts-1`
    (TiCDC semantics), proven by an integration test covering back-to-back
    updates on the same key.
- Failure handling:
  - Missing old_value on update/delete transitions to `NEEDS_REBUILD`.
  - Single commit_ts too large for one apply transaction transitions to
    `NEEDS_REBUILD` (`commit_ts_batch_too_large`).
  - Region topology changes are handled without silent holes in coverage; global
    resolved-ts does not advance while any segment is unhealthy/reconfiguring.
  - GC safepoint passed transitions to `NEEDS_REBUILD`.
  - Service safe point refresh is only performed by the lease owner (8.4) and
    is bounded by `max_service_safe_point_lag_seconds`; exceeding the budget
    stops refresh, and `NEEDS_REBUILD` only happens once GC safety is actually
    lost.
  - CDC reconnects are idempotent (drop `commit_ts <= AppliedBaseTs`).
- Performance:
  - Bounded buffers and bounded concurrency; no Rust locks held across `.await`.
  - Hot path `/vector_search` adds at most one extra KV read (meta) and does not
    add extra table RPCs.
  - The extra meta read is observable via `tikv_worker_spfresh_search_stage_micros`
    (stage `meta_get`).
- Operability:
  - Metrics + logs + debug endpoint implemented.
  - Rebuild procedure documented and validated in an integration test.

Rollout checklist:
1) Config:
   - Buffer limits and apply batch sizes.
   - `/vector_search` latest guardrail: `vector_search.max_start_ts_age_ms`.
   - Service safe point TTL and refresh interval (if enabled).
   - Service safe point GC budget: `max_service_safe_point_lag_seconds`.
2) Alerts:
   - `IndexState=NEEDS_REBUILD` immediate page.
   - Lag seconds above threshold.
   - Frequent CDC reconnects.
3) Runbook:
   - How to trigger rebuild (TiDB DDL -> `/vector_load` rebuild).
   - How to confirm recovery (AppliedBaseTs moving, lag decreasing).
4) Validation:
   - End-to-end correctness tests with cross-region updates.
   - Chaos: leader transfer, region split, worker restart.

-------------------------------------------------------------------------------

## Open Questions

1) None (v1).
