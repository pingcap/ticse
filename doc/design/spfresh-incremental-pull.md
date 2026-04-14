# SPFresh Vector Index Incremental Maintenance via Pull-Based Change Scan (Design v3)

Status: Draft (revised)

This document supersedes the CDC push-based design (v1) with a **pull-based** approach.
tikv-worker no longer subscribes to TiKV CDC EventFeed; instead, it actively scans
committed MVCC changes from TiKV at its own pace, completely eliminating backpressure
problems.

-------------------------------------------------------------------------------

## 1) Problem with CDC Push Model (v1)

The v1 design uses TiKV CDC `EventFeed` gRPC streaming to push `ChangeDataEvent`s to
tikv-worker. This has a fundamental backpressure problem:

1. **TiKV pushes observed (real-time) events through an unbounded channel.** The only
   protection is a shared `MemoryQuota` (default 512 MB). When the quota is exhausted,
   the CDC delegate is immediately deregistered -- not paused.

2. **tikv-worker consumes events serially** in the owner loop (`poll_store_once` per
   store). SPFresh `batch_insert` / `delete` operations are expensive and block event
   consumption.

3. **Buffer overflow is catastrophic.** When the in-memory buffer exceeds budget
   (16K events / 128 MB), the index transitions to `NeedsRebuild` -- a full index
   rebuild is required.

4. **No application-level flow control.** The gRPC HTTP/2 window is the only implicit
   backpressure, which is insufficient under sustained write load.

Result: under high TiDB write throughput, the incremental pipeline reliably fails
and triggers expensive full rebuilds.

-------------------------------------------------------------------------------

## 2) Design Overview: Pull-Based Change Scan

### Core idea

Replace the CDC push model with a pull model:

```
  v1 (push):  TiKV CDC ──push──→ tikv-worker (backpressure problem)
  v2 (pull):  TiKV     ←─pull──  tikv-worker (worker controls pace)
```

tikv-worker periodically calls a new TiKV RPC `ScanChanges` to fetch committed MVCC
changes since its last watermark (`applied_base_ts`). It processes them and advances
the watermark. The scanning pace is entirely controlled by tikv-worker.

### Architecture

```
TiDB writes base table (unchanged)
         │
         ▼
TiKV Raft ──→ MVCC (write CF + lock CF)
         ▲
         │  ScanChanges RPC (request-response, per region)
         │
tikv-worker ──→ resolve locks ──→ collect net diffs (in memory)
         │                              │
         │  get target_ts from PD       ▼
         │                        atomic TiKV txn:
         └───────────────────────   apply mutations + advance applied_base_ts
```

### Key properties

- **Zero write amplification.** No extra KV writes. Reads existing MVCC versions.
- **No backpressure problem.** tikv-worker controls how much data to fetch per round.
  Pending changes accumulate in TiKV's MVCC, which already stores them.
- **No CDC subscription management.** No gRPC bidirectional streams, no region
  subscribe/deregister, no reconnection logic, no store-level connection caching.
- **Simple request-response RPC.** Each `ScanChanges` call is a stateless unary (or
  server-streaming) RPC against a single region leader.
- **Single global watermark.** One `applied_base_ts` per index -- same invariant as
  v1, preserving the read-path contract `table_lookup_ts = applied_base_ts`.
- **Atomic apply.** All index mutations and the watermark advance happen inside a
  single TiKV pessimistic transaction, identical to the v1 `apply_ready` model.

-------------------------------------------------------------------------------

## 3) New TiKV RPC: `ScanChanges`

### Interface

```protobuf
message ScanChangesRequest {
    kvrpcpb.Context context = 1;  // region_id, peer, region_epoch
    bytes  start_key   = 2;       // scan key range lower bound (inclusive)
    bytes  end_key     = 3;       // scan key range upper bound (exclusive)
    uint64 after_ts    = 4;       // only return entries with commit_ts > after_ts
    uint64 up_to_ts    = 5;       // only return entries with commit_ts ≤ up_to_ts (required)
    uint32 limit       = 6;       // max number of **deduplicated** entries (0 = no limit)
    bool   need_value  = 7;       // whether to return the latest value for each key
    bool   need_old_value = 8;    // whether to return old_value for each key
}

message ScanChangesResponse {
    errorpb.Error region_error = 1;
    repeated ChangedEntry entries  = 2;   // committed per-key net changes
    repeated LockEntry    locks    = 3;   // uncommitted locks in [start_key, end_key)
    bool    has_more               = 4;   // true if limit was hit; call again to continue
    bytes   next_start_key         = 5;   // resume key if has_more = true
}

message ChangedEntry {
    bytes  key         = 1;   // raw user key (handle-encoded row key)
    bytes  value       = 2;   // latest value as of up_to_ts (empty = row deleted)
    bytes  old_value   = 3;   // value as of after_ts (empty = row did not exist)
    uint64 commit_ts   = 4;   // commit_ts of the latest version ≤ up_to_ts (diagnostics)
}

message LockEntry {
    bytes  key         = 1;
    uint64 start_ts    = 2;
    bytes  primary_key = 3;
    uint64 lock_ttl    = 4;
}
```

Key difference from v1 draft: the response contains **per-key net diffs**, not raw
intermediate MVCC versions. See §3.2 for why.

### 3.1) Why `up_to_ts` is required (not optional)

The `ScanChanges` RPC computes per-key **net diffs** server-side: for each modified
key, it collapses all intermediate versions in `(after_ts, up_to_ts]` into a single
`{value, old_value}` pair. This computation **depends on** `up_to_ts`:

- The `value` field must be the row's value at the **latest version with
  `commit_ts ≤ up_to_ts`**, not the latest version at snapshot time.
- Without `up_to_ts`, the server would include versions with `commit_ts > target_ts`
  in the net diff. The client cannot undo this: once intermediate versions are
  collapsed, the client has no way to extract "the value at `up_to_ts`".

Example: key K has versions at commit_ts 150 (v1) and 250 (v2), with `after_ts = 100`
and `target_ts = 200`:
- **Correct** (with `up_to_ts = 200`): `{value: v1, old_value: v0}` -- v2 excluded.
- **Wrong** (without `up_to_ts`): `{value: v2, old_value: v0}` -- v2 included because
  the scanner sees the snapshot. Client cannot recover v1 from this response.

Therefore `up_to_ts` is a **required** parameter. The implementation filters the
`CloudDeltaScanner` output to `commit_ts ≤ up_to_ts` before computing the net diff.

### 3.2) Implementation

The handler wraps the existing `CloudDeltaScanner`, but post-processes its output to
produce per-key net diffs:

1. Create a `CloudDeltaScanner(snap, after_ts, start_key, end_key, filter_by_ts=true)`.
2. Iterate all `DeltaEntry` items. The scanner returns entries ordered by
   `(raw_key ASC, commit_ts DESC)` -- for a given key, the newest version comes first.
3. **Filter by `up_to_ts`**: skip any entry with `commit_ts > up_to_ts`. This is
   essential for correct net-diff computation (see §3.1).
4. **Per-key dedup / net-diff logic:**
   - For each key, record only the **first** (newest, within window) entry's `value`
     as the net value.
   - Record the **last** (oldest, within window) entry's `old_value` as the net old
     value (this is the value that existed at `after_ts`).
   - Skip all intermediate versions entirely.
   - Emit one `ChangedEntry` per key with the net `(value, old_value)`.
5. `DeltaEntry::Lock` items with non-pessimistic lock types → emit as `LockEntry`.
   Only include locks with `start_ts ≤ up_to_ts` (locks with higher `start_ts` cannot
   produce commits in the window).
6. **Pagination limit** (`limit`): counts **deduplicated** entries (one per key, not
   per raw MVCC version). When the limit is reached, the current key must be fully
   consumed (all its versions collapsed) before stopping -- never split a key's
   versions across pages. Set `has_more = true` and `next_start_key` to the next
   unprocessed key.

This net-diff approach means the caller never sees intermediate versions. A row that
changes v0 → v1 → v2 in `(after_ts, up_to_ts]` produces a single entry
`{value: v2, old_value: v0}`.

### 3.3) Why net diff, not raw intermediate versions

`CloudDeltaScanner` returns **all** MVCC versions with `commit_ts > after_ts`, including
intermediate versions. For example, if a row changes `v0 → v1 → v2` in the scan window:

```
CloudDeltaScanner output (descending commit_ts per key):
  Entry 1: key=K, value=v2, old_value=v1, commit_ts=200
  Entry 2: key=K, value=v1, old_value=v0, commit_ts=150
```

If tikv-worker naively applies each entry as a separate operation, it would:
1. Delete v1 (old_value of entry 1) from index -- but v1 was never in the index!
2. Insert v2
3. Delete v0 (old_value of entry 2)
4. Insert v1 -- but v1 should not be in the final index!

This produces a corrupt index. The v1 CDC design solves this by buffering all events
per `commit_ts` and applying them in commit_ts order (ascending). The pull-based
design could do the same, but this reintroduces complex ordering logic.

Instead, the `ScanChanges` RPC itself computes the net diff per key, so the caller
receives exactly one `{value: v2, old_value: v0}` per modified key. The apply logic
becomes trivially correct:

```
match (entry.value, entry.old_value):
    (non-empty, empty)     → Insert (new row)
    (non-empty, non-empty) → Update: delete(old_vector) + insert(new_vector)
    (empty, non-empty)     → Delete(old_vector)
    (empty, empty)         → No-op (should not occur)
```

Note: `value` and `old_value` are raw TiDB row bytes. The caller must decode them
using `table_codec` to extract the vector column payload before calling SPFresh APIs.
A decode failure (missing vector column, corrupt row) triggers `NeedsRebuild`.

### 3.4) Efficiency

The `CloudDeltaScanner` uses `SnapAccess::new_delta_write_iterator(since_ts)` which
leverages per-SST `max_ts` statistics to skip entire files whose `max_ts <= after_ts`.
This makes scanning efficient when only a small fraction of the key range has changed
since `after_ts`.

The per-key net-diff computation adds negligible overhead: it requires only tracking the
current key and first/last entry, with O(1) extra memory.

-------------------------------------------------------------------------------

## 4) tikv-worker Pull Loop

### Watermark model: single global `applied_base_ts`

The index maintains a **single global** `applied_base_ts`, identical to v1. This is the
timestamp up to which the index is guaranteed to reflect all base-table commits:

```
Invariant: ∀ commit with commit_ts ≤ applied_base_ts affecting the indexed table,
           the SPFresh index contains the committed vector (or reflects its deletion).
```

The read path (`vector_search.rs:265-269`) uses `table_lookup_ts = applied_base_ts`.
This invariant would break if different regions advanced independently -- a region at
ts=100 could insert vectors that are not discoverable via table lookup at ts=80
(the global min). **Therefore, all regions must be scanned to the same target before
the global watermark advances.**

### Target timestamp: PD TSO

Each pull round begins by obtaining a **target timestamp** from PD:

```
target_ts = pd.get_tso()
```

This is a globally unique, monotonically increasing timestamp from the PD timestamp
oracle. It defines the upper bound of changes to process in this round: we will apply
all committed changes with `commit_ts ∈ (applied_base_ts, target_ts]`.

The watermark only advances to `target_ts` after **all regions** have been fully scanned
and all their changes applied atomically.

### Safety proof: no missed commits after lock resolution

**Claim**: After resolving all locks with `start_ts ≤ target_ts` in the scanned key
range, it is safe to advance `applied_base_ts` to `target_ts`. No future commit can
produce a `commit_ts ≤ target_ts` for any key in the scanned range.

**Proof**:

1. In TiKV's transaction model, a transaction with `start_ts = S` can only commit with
   `commit_ts = C` where `C > S` and `C` is obtained from PD after prewrite succeeds.

2. For a commit to have `commit_ts ≤ target_ts`, the transaction must have
   `start_ts < commit_ts ≤ target_ts`, so `start_ts < target_ts`.

3. Such a transaction must have a prewrite lock with `start_ts < target_ts` at some
   point before committing. At scan time, either:
   - (a) The lock is still present → it is included in `resp.locks`, and we resolve it
     (forcing commit or rollback). If committed, the committed entry appears in the
     re-scan.
   - (b) The lock has already been committed → the committed entry has
     `commit_ts ≤ target_ts` and is already visible in the write CF scan.
   - (c) The lock has already been rolled back → no commit is produced.

4. After all locks with `start_ts ≤ target_ts` are resolved, case (a) is eliminated.
   Any new prewrite that arrives after our scan must have `start_ts > target_ts`
   (because PD TSO is monotonic and we obtained `target_ts` before the scan), so its
   `commit_ts > start_ts > target_ts`. ∎

Note: this is equivalent to how TiDB's `resolved_ts` works in CDC, but computed
on-demand by the scanner + lock resolver rather than pushed asynchronously.

### Main loop (per index)

The loop has two distinct phases: **scan phase** (read-only, collects changes) and
**apply phase** (single atomic write transaction). This mirrors the v1 architecture
where `apply_ready` puts all SPFresh mutations + `put_applied_base_ts` inside one
`run_transaction_typed` call (see `spfresh_incremental.rs:371-406`).

```
loop {
    // ── Scan Phase (read-only, collect changes in memory) ─────────

    // Step 0: Obtain target timestamp from PD
    target_ts = pd.get_tso()

    // Step 1: Scan all regions, collecting net-diff entries
    let mut all_entries: Vec<ChangedEntry> = vec![]

    for each region covering the table key range:

        // Step 1a: Resolve locks, then scan committed changes
        resolve_locks_for_region(region, applied_base_ts, target_ts)

        // Step 1b: Paginated scan of committed changes
        let mut page_start_key = region.start_key
        loop {
            resp = ScanChanges(region,
                start_key = page_start_key,
                end_key   = region.end_key,
                after_ts  = applied_base_ts,
                up_to_ts  = target_ts,
                limit     = PAGE_LIMIT,
                need_value = true, need_old_value = true)

            if resp.region_error is not None:
                handle_region_error(resp.region_error)  // see §4.4
                retry or re-discover regions

            all_entries.extend(resp.entries)

            if resp.has_more:
                page_start_key = resp.next_start_key
                continue
            break
        }

    // ── Apply Phase (single atomic transaction) ───────────────────

    // Step 2: Apply all collected mutations + advance watermark atomically
    run_transaction_typed(store, |txn| {
        verify_and_renew_owner_lease(txn, ...)
        let ctx = IndexContext::new(txn, distance_metric, LEAF_LEVEL)

        for entry in all_entries:
            // Decode row bytes → extract vector column
            let (old_vec, new_vec) = decode_vectors(entry, vector_column_id)
            match (new_vec, old_vec):
                (Some(v), None)    → ctx.batch_insert(v)
                (Some(v), Some(o)) → ctx.delete(o); ctx.batch_insert(v)
                (None, Some(o))    → ctx.delete(o)

        txn.put_applied_base_ts(AppliedBaseTs(target_ts))
    })

    applied_base_ts = target_ts
    sleep(poll_interval)  // e.g. 100ms-1s, tunable
}
```

**Why this is safe and does not recreate the buffer problem:**

The scan phase collects `ChangedEntry` items in memory. This is bounded by:
1. **`poll_interval`**: frequent polling means small `target_ts - applied_base_ts` gaps,
   so few committed changes per round.
2. **Net-diff dedup**: each key appears at most once regardless of how many
   intermediate MVCC versions exist.
3. **Worker controls the pace**: unlike push-based CDC where TiKV decides the volume,
   the worker can reduce `poll_interval` to keep per-round data small.

In practice, the per-round data volume is comparable to what v1 accumulates in its
`BTreeMap<commit_ts, BufferedCommit>` between successive `apply_ready` calls. The
v1 defaults allow up to 16K events / 128 MB (see `spfresh_incremental_lifecycle.rs:
150-151`); the pull model keeps well below these limits by controlling poll frequency.

**Why per-region / per-page commits would break correctness:**

If the loop committed SPFresh mutations per-region (or per-page) and only advanced
`applied_base_ts` at the end, the index would temporarily contain vectors from
later regions while the watermark still reflects an earlier state. The read path
uses `table_lookup_ts = applied_base_ts`, so it would perform table lookups at the
old timestamp -- potentially missing rows that the index already references. This
breaks the read-path invariant. Therefore all mutations and the watermark advance
must be atomic, exactly as in v1.

### 4.1) Lock resolution protocol

Lock resolution happens **before** the committed-data scan for each region. The goal
is to ensure all transactions with `start_ts ≤ target_ts` have been resolved (committed
or rolled back) so that no future commit can produce `commit_ts ≤ target_ts`.

```
fn resolve_locks_for_region(region, applied_base_ts, target_ts):
    let max_retries = 10
    for attempt in 0..max_retries:

        // Scan locks in the region's key range
        resp = ScanChanges(region,
            start_key = region.start_key,
            end_key   = region.end_key,
            after_ts  = applied_base_ts,
            up_to_ts  = target_ts,
            limit     = 0,          // need all locks, not paginated
            need_value = false,      // only care about locks in this call
            need_old_value = false)

        // Filter: only resolve locks with start_ts ≤ target_ts
        let relevant_locks = resp.locks.filter(|l| l.start_ts <= target_ts)
        if relevant_locks.is_empty():
            return  // All locks resolved; safe to scan committed data

        // Resolve each lock via CheckTxnStatus + ResolveLock
        for lock in relevant_locks:
            // CheckTxnStatus on the primary key determines the txn's fate
            let status = CheckTxnStatus(
                primary_key = lock.primary_key,
                lock_ts     = lock.start_ts,
                caller_start_ts = target_ts,
                current_ts  = pd.get_tso(),
                rollback_if_not_exist = true)

            match status.action:
                TTLNotExpired =>
                    // Transaction is still live; wait for its TTL to expire
                    sleep(min(lock.lock_ttl remaining, MAX_LOCK_WAIT))
                    // Will retry on next loop iteration
                Committed(commit_ts) | Rolled_back =>
                    // Primary resolved; now resolve secondary locks in our range
                    ResolveLock(region, lock.start_ts, status.commit_ts_or_0)

    // Exhausted retries -- a very long-lived transaction is blocking progress
    return Err(LockResolutionTimeout)
```

**Key points:**
- `CheckTxnStatus` operates on the **primary key** of the lock (which may be in a
  different region). It checks whether the transaction has been committed, rolled back,
  or is still pending. If the lock's TTL has expired, TiKV rolls it back.
- `ResolveLock` operates on **secondary keys in our region**. After the primary is
  resolved, we tell TiKV to commit or rollback the secondary locks.
- The TTL backoff prevents busy-looping on a live transaction that hasn't expired yet.
  `MAX_LOCK_WAIT` should be short (e.g. 1-3 seconds) to avoid blocking the pull loop.
- If retries are exhausted, the round fails and will be retried in the next poll cycle.
  This is safe because `applied_base_ts` has not advanced.

### 4.2) Why `target_ts` comes from PD, not from TiKV snapshot

The previous draft defined `snapshot_ts` as "the current region apply index", which is
a raft log index -- not an MVCC timestamp. MVCC timestamps are PD TSO values (globally
ordered), while raft apply indices are per-region local counters.

Using a PD TSO as `target_ts` has the correct semantics:

- It is globally ordered across all regions, so scanning all regions "up to target_ts"
  is well-defined and consistent.
- The safety proof in §4 relies on PD TSO monotonicity: any new `start_ts` obtained
  after `target_ts` must be `> target_ts`.
- The `after_ts` parameter to `CloudDeltaScanner` is already a PD TSO (`applied_base_ts`),
  so using another PD TSO as the upper bound maintains type consistency.

### 4.3) Why resolve locks uses `target_ts`, not an unbounded snapshot

We only need to resolve locks with `start_ts ≤ target_ts`. Locks with
`start_ts > target_ts` cannot produce commits with `commit_ts ≤ target_ts` (since
`commit_ts > start_ts`), so they are safe to ignore.

The `ScanChanges` RPC returns locks with `start_ts ≤ up_to_ts` (server-side filtered).
The caller does not need additional client-side lock filtering.

### 4.4) Region error handling

The `ScanChanges` response may contain a `region_error` (e.g., `NotLeader`,
`EpochNotMatch`, `ServerIsBusy`, `StaleCommand`). Handling:

| Error | Action |
|-------|--------|
| `NotLeader` | Refresh region cache from PD, retry with new leader |
| `EpochNotMatch` | Region has split/merged; re-discover regions via PD `scan_regions` and restart the current round from the beginning (all regions must be re-scanned for the same `target_ts`) |
| `ServerIsBusy` | Backoff and retry |
| `StaleCommand` | Retry (region leader may have changed) |

**Important**: On `EpochNotMatch`, the region list has changed. Since the global
watermark requires all regions to be scanned to the same `target_ts`, we must restart
the scan phase for the entire round (discard previously collected `all_entries` for
this round). This is safe because no mutations have been applied yet -- the scan phase
is read-only.

### 4.5) Pagination

If a single region has many changes, `ScanChanges` uses `limit` + `has_more` +
`next_start_key` to paginate. Key properties:

1. **`limit` counts deduplicated entries** (one per key), not raw MVCC versions.
   A key with 10 intermediate versions counts as 1 toward the limit.

2. **Never split a key across pages.** When the limit is reached mid-key (during
   net-diff accumulation), the server finishes processing the current key before
   stopping. This ensures each key's net diff is complete in a single response.

3. **`next_start_key`** is the raw user key immediately after the last emitted key.
   The caller uses it as `start_key` in the next `ScanChanges` call.

4. **Pagination is region-local.** Each region is paginated independently. Cross-region
   pagination uses the region list from PD (see main loop in §4).

5. **Lock resolution happens once per region**, before pagination begins. Since locks
   are resolved for the entire region key range up-front, paginated data scans do not
   encounter new locks (any new lock must have `start_ts > target_ts` per the safety
   proof).

### 4.6) Crash recovery

If tikv-worker crashes during a pull round, it must recover to a consistent state.
The key invariant: **the atomic apply transaction either commits fully (mutations +
`applied_base_ts` advance) or not at all.** This is guaranteed by the TiKV pessimistic
transaction.

There are only two possible crash states:

1. **Crash during scan phase** (before the apply transaction commits): No mutations
   have been applied, `applied_base_ts` is unchanged. Recovery: simply start a fresh
   round from `applied_base_ts`. The scan phase is read-only and idempotent.

2. **Crash during or after the apply transaction commit**: The transaction either
   committed (all mutations + new `applied_base_ts` are visible) or was rolled back
   (nothing changed). Either way, recovery reads `applied_base_ts` from TiKV and
   starts a fresh round.

**No persisted scan progress is needed.** Unlike the previous design draft, there is
no per-page commit that requires tracking `resume_key`. Because all mutations are
applied in a single atomic transaction at the end of the round, a crash at any point
during the scan phase simply discards the in-memory collected entries and restarts.

This is a significant simplification over the previous design, which required persisting
`{pending_scan_ts, pending_region_idx, resume_key}` for crash recovery. That complexity
was only necessary if mutations were committed incrementally (per-page or per-region),
which we have ruled out for correctness reasons (see §4 "Why per-region commits would
break correctness").

**Edge case -- very large rounds**: If the per-round data volume is so large that
collecting all entries in memory is infeasible, the solution is to reduce `target_ts`
closer to `applied_base_ts` (process a shorter time window per round), not to introduce
per-page commits. The poll interval and a configurable `max_entries_per_round` limit
provide this control.

-------------------------------------------------------------------------------

## 5) Multi-Worker Concurrency

### Current limitation (v1)

v1 uses a global `IncrementalOwnerLease` -- only one tikv-worker can maintain a
given index. Other workers are idle standby.

### v2 Phase 1: Single worker, pull-based (same as v1 concurrency model)

Phase 1 retains the single-owner model. The only change is replacing the CDC event
loop with the pull-based scan loop. This alone solves the backpressure problem.

The single global `applied_base_ts` and single-writer model mean no concurrency
concerns for the index.

### v2 Phase 2: Multi-worker (future)

Multiple workers can concurrently scan different regions, but the global watermark
model requires **barrier synchronization**:

```
tikv-worker-0: scans regions [1, 3, 5] for target_ts=T
tikv-worker-1: scans regions [2, 4, 6] for target_ts=T
                         │
                         ▼  barrier: all workers report "done for T"
                         │
                  advance applied_base_ts = T
```

**Coordination requirements:**

1. **Target_ts agreement.** All workers must use the same `target_ts` for a given round.
   A coordinator (or the owner worker) obtains `target_ts` from PD and distributes it.

2. **Region assignment.** Options:
   - **Static partitioning**: `hash(region_id) % num_workers`.
   - **Lease-based**: each worker acquires per-region leases.

3. **Barrier and watermark advance.** The watermark can only advance after all workers
   confirm all regions are scanned for `target_ts`. This can be implemented as:
   - Each worker writes a per-worker completion marker to TiKV.
   - The coordinator checks all markers before advancing `applied_base_ts`.

4. **SPFresh concurrent writes.** Multiple workers calling `index.batch_insert()` and
   `index.delete()` concurrently requires SPFresh to support concurrent mutations.
   Options:
   - Single writer thread with work queue (workers submit batches).
   - Per-partition locking within SPFresh.

### Phased rollout

- **Phase 1**: Single worker per index, pull-based scan. Solves backpressure.
- **Phase 2**: Multi-worker with barrier synchronization. Requires SPFresh concurrent
  write support and distributed coordination.

-------------------------------------------------------------------------------

## 6) Comparison with Alternatives

### Alternative A: TiDB writes change records to a separate KV range

TiDB writes `(handle, vector)` change records into an index-specific KV range during
DML. tikv-worker scans and deletes consumed records.

| Dimension | Assessment |
|-----------|-----------|
| Write amplification | High: vector data written twice (base table + change record) |
| Atomicity | Good: same TiDB transaction |
| Key encoding | Problematic: commit_ts unknown at prewrite time, cannot encode in key for ordering |
| GC / tombstone | Consumed records leave MVCC tombstones until GC |
| TiDB changes | Medium: modify DML mutation path |
| TiKV changes | None |

**Rejected** due to write amplification and commit_ts encoding difficulty.

### Alternative B: Keep CDC stream for resolved_ts only, pull data separately

Use CDC only for resolved_ts signals, pull actual data via ScanChanges.

| Dimension | Assessment |
|-----------|-----------|
| Complexity | Still requires CDC subscription management for resolved_ts |
| Benefit over pure pull | Resolved_ts is available without scanning lock CF |

**Not needed.** Scanning lock CF + CheckTxnStatus is simpler than maintaining CDC
subscriptions, and the lock count is typically small.

### Alternative C: CDC with application-level flow control (improve v1)

Add backpressure to the CDC pipeline: decouple consumption from apply, pause
consumption when buffer is near-full.

| Dimension | Assessment |
|-----------|-----------|
| Backpressure | Better but not eliminated: gRPC stream still pushes |
| Complexity | High: async pipeline, bounded channels, pause/resume logic |
| Fundamental issue | Still push-based; TiKV decides when to send |

**Partially viable** as a short-term fix but does not solve the fundamental issue.

-------------------------------------------------------------------------------

## 7) GC Safety

Unchanged from v1. tikv-worker must prevent TiKV GC from collecting MVCC versions
that have not been consumed yet.

- Register a **PD keyspace service safepoint** at `applied_base_ts` with TTL = 60s,
  refreshed every 20s.
- If GC advances past `applied_base_ts`, the index transitions to `NeedsRebuild`.

The existing `spfresh_incremental_lifecycle.rs` safepoint logic can be reused as-is.

Note: since `applied_base_ts` is a single global value (not per-region min), the GC
safepoint registration is identical to v1.

-------------------------------------------------------------------------------

## 8) Read Path

Unchanged from v1:

- `index_search_ts = req.start_ts` (latest TSO)
- `table_lookup_ts = applied_base_ts`
- Reject requests where `start_ts` is too old (`max_start_ts_age_ms`).
- If `IndexState != Ready`, return `CONFLICT`.

The `applied_base_ts` remains a single global watermark, identical to v1. The
`vector_search.rs:265-269` code path requires no changes.

-------------------------------------------------------------------------------

## 9) Fail-Fast and NeedsRebuild

The following conditions still trigger `NeedsRebuild`:

| Condition | Trigger |
|-----------|---------|
| GC safety violation | GC safepoint advanced past `applied_base_ts` |
| Old value missing | `need_old_value` requested but scanner returns `OldValue::None` for an update/delete |
| SPFresh delete miss | Attempting to delete a vector not found in the index |
| Row decode failure | Cannot decode row bytes or extract vector column from `value`/`old_value` |
| Lock resolution timeout | Exhausted retries waiting for a long-lived transaction to resolve |

**Removed** from v1 (no longer applicable):
- `BufferBudgetExceeded` -- cannot happen; tikv-worker controls scan volume via
  `poll_interval` and `limit`.
- `DuplicateEventMismatch` -- cannot happen; MVCC snapshot scan is deterministic.
- `CommitTsBatchTooLarge` -- cannot happen; no per-commit-ts buffering.

Note on `SPFreshDeleteMiss`: Since the apply phase is atomic (single transaction),
crash recovery never replays partially-applied mutations. If `SPFreshDeleteMiss`
occurs during normal operation, it indicates a real inconsistency (not a replay)
and correctly triggers `NeedsRebuild`.

-------------------------------------------------------------------------------

## 10) Changes Required

### TiKV

| Change | Files | Effort |
|--------|-------|--------|
| Add `ScanChanges` RPC definition | New proto, `src/server/service/kv.rs` | Medium |
| Implement `ScanChanges` handler with per-key net-diff and `up_to_ts` filtering | New file or in `src/storage/mod.rs`, wrapping `CloudDeltaScanner` with dedup | Medium |
| Expose lock information in scan results (filtered by `start_ts ≤ up_to_ts`) | Already available from `CloudDeltaScanner` | Low |

### tikv-worker

| Change | Files | Effort |
|--------|-------|--------|
| New pull-based scan loop (scan phase + atomic apply phase) | New `spfresh_pull_scan.rs` (replaces `spfresh_cdc_subscriptions.rs`) | Medium |
| Lock resolution logic (`CheckTxnStatus` + `ResolveLock` + TTL backoff) | In pull scan loop | Medium |
| Simplify `IndexIncrementalUpdater` | `spfresh_incremental.rs` -- remove buffer/resolved_ts/dedup logic | Medium |
| Simplify lifecycle manager | `spfresh_incremental_lifecycle.rs` -- remove CDC owner loop | Medium |
| Region discovery + error handling | Reuse PD `scan_regions`, add retry logic for region errors | Low |

### TiDB

No changes required.

### Removed code

| Module | Reason |
|--------|--------|
| `spfresh_cdc_subscriptions.rs` | Entire CDC subscription management replaced by pull scan |
| `spfresh_cdc_row.rs` | CDC `EventRow` parsing no longer needed; `ScanChanges` returns structured entries |
| CDC-related parts of `spfresh_incremental_lifecycle.rs` | Owner loop simplified to pull loop |
| Buffer management in `spfresh_incremental.rs` | `BTreeMap` buffer, resolved_ts tracking, budget enforcement all removed |
| Persisted scan progress metadata | Not needed; atomic apply eliminates crash-recovery state |

-------------------------------------------------------------------------------

## 11) Implementation Plan

### Phase 1: Pull-based scan, single worker (solves backpressure)

1. Define `ScanChanges` protobuf messages (including `up_to_ts` as required field).
2. Implement `ScanChanges` handler in TiKV:
   - Wrap `CloudDeltaScanner` with `up_to_ts` filtering + per-key net-diff.
   - Return `LockEntry` for non-pessimistic locks with `start_ts ≤ up_to_ts`.
   - Support pagination: `limit` counts deduplicated keys; never split a key.
3. Implement pull loop in tikv-worker:
   - Obtain `target_ts` from PD TSO each round.
   - **Scan phase**: for each region, resolve locks, then paginated scan collecting
     `ChangedEntry` items into `Vec<ChangedEntry>`.
   - **Apply phase**: single `run_transaction_typed` applying all collected mutations
     + `put_applied_base_ts(target_ts)`. Same pattern as v1 `apply_ready`.
   - Handle region errors (NotLeader, EpochNotMatch) with retry/restart.
4. Simplify `IndexIncrementalUpdater`:
   - Remove `BTreeMap` buffer, resolved_ts tracking, buffer budget enforcement.
   - The pull loop directly feeds collected entries to the apply transaction.
5. Update lifecycle manager to use pull loop instead of CDC owner loop.
6. Test with 60K dataset (`tidb-vector-bench`), then 1M/10M (`VectorDBBench`).

### Phase 2: Multi-worker (horizontal scaling)

1. Implement barrier-based watermark advancement.
2. Implement region assignment (lease-based or hash-based).
3. Investigate and implement SPFresh concurrent write support.
4. Test with multiple tikv-worker instances.

### Phase 3: Cleanup

1. Remove CDC-based incremental code (`spfresh_cdc_subscriptions.rs`, `spfresh_cdc_row.rs`).
2. Remove CDC delegate old_value timestamp fix (if no other consumers need it).
3. Update documentation and metrics.

-------------------------------------------------------------------------------

## Appendix A: CloudDeltaScanner Iteration Order

For reference, `CloudDeltaScanner` (`src/storage/txn/cloud_store.rs:637-746`) iterates
the write CF in `(raw_key ASC, commit_ts DESC)` order:

- Within the same key, versions are ordered newest-first (descending `commit_ts`).
- The scanner tracks `current_raw_key` to detect key boundaries.
- When the next entry has a different key, the scanner determines `old_value`:
  - If `filter_by_ts` is set: calls `get_old_value(key, commit_ts - 1)` to read the
    version just before the oldest scanned version.
  - Otherwise: returns `OldValue::None`.
- When the next entry has the same key (previous version): uses that entry's value
  directly as `old_value`.

The `ScanChanges` RPC leverages this ordering: for each key, the first entry yielded
(after `up_to_ts` filtering) is the newest version within the window (net value), and
the last entry's `old_value` is the value at `after_ts` (net old value).

## Appendix B: Summary of Review Fixes

### v1 draft → v2

| Issue | v1 Draft | v2 Fix |
|-------|----------|--------|
| Per-region watermarks break recall | Each region has independent `applied_base_ts`; global = min | Single global `applied_base_ts`; advance only after all regions scanned to same `target_ts` |
| Intermediate MVCC versions cause corrupt apply | Direct apply of raw scanner output double-processes multi-update rows | RPC returns per-key net diff; apply is trivially correct |
| `snapshot_ts` defined as raft apply index | Conflates raft log index with MVCC timestamp | `target_ts` defined as PD TSO; formal safety proof provided |
| Pagination crash recovery incomplete | `resume_key` described as optional | Full crash recovery protocol specified |

### v2 → v3

| Issue | v2 Problem | v3 Fix |
|-------|------------|--------|
| Atomicity of apply vs watermark | Main loop implied per-region mutation commits, breaking read-path invariant if crash occurs mid-round | Explicit two-phase design: read-only scan phase → single atomic `run_transaction_typed` for all mutations + `applied_base_ts` (same as v1 `apply_ready` pattern) |
| `up_to_ts` was optional | Net-diff without `up_to_ts` includes versions beyond `target_ts`; client cannot undo server-side dedup | `up_to_ts` is required RPC parameter; server filters before computing net diff |
| Two crash recovery state models | Document showed both `{applied_base_ts, pending_scan_ts, resume_key}` and `{..., pending_region_idx}` with unclear scope | Eliminated entirely: atomic apply means crash at any point → restart from `applied_base_ts`. No persisted scan progress needed |
| Lock resolution underspecified | Only `CheckTxnStatus` mentioned; missing `ResolveLock` for secondaries, TTL backoff, retry limit | Full protocol: `CheckTxnStatus` + `ResolveLock` + TTL-based backoff + max retries (§4.1) |
| Limit counted raw MVCC versions | Ambiguous whether `limit` was pre- or post-dedup | `limit` counts deduplicated keys; never split a key across pages (§4.5) |
| Lock filtering incomplete | All locks returned regardless of `start_ts` | Server filters locks to `start_ts ≤ up_to_ts`; client needs no extra filtering |
| Row decode not mentioned | `value`/`old_value` are raw bytes; decode step missing | Explicit note: caller decodes via `table_codec`; failure → `NeedsRebuild` (§3.3) |
| Region error handling missing | No mention of `NotLeader`, `EpochNotMatch` etc. | Region error table + `EpochNotMatch` requires round restart (§4.4) |
