# EXTRA_CF Encoding Compatibility And Replacement

This repository reads **two legacy EXTRA_CF key encodings** for transaction
status records:

- **Original legacy**: `raw_key + BigEndian(start_ts.reverse_bits())`
- **Descending-suffix legacy**: `raw_key + BigEndian(!start_ts)` (TiKV
  `encode_u64_desc` suffix)

Reads are **backward-compatible** (they try both encodings).

Current write behavior:
- A `Legacy` shard, including the activation Raft entry itself, writes the
  descending-suffix legacy encoding to EXTRA_CF.
- Entries after the replicated activation boundary write the prefix-safe
  `txn_status` CF. Its physical key is the complete logical key and its LSM
  version is the Raft `SnapVersion`; transaction timestamps are in the value.
- Reads merge `txn_status` and both EXTRA_CF encodings. Conflicting histories
  fail closed.

## Correctness Boundary

Neither encoding is a complete TiKV MVCC key encoding. TiKV first applies a
self-delimiting memcomparable encoding to the logical user key and only then
appends the timestamp. EXTRA_CF appends the timestamp directly to the raw key.

Consequently, both formats require raw keys to be prefix-free. API v2 does not
provide that guarantee. For example, with `A = "_sys_user_a"` and
`B = "_sys_user_admin"`, `A < B` but `A || timestamp` can sort after `B`.
This breaks any code that treats the physical EXTRA_CF order as logical key
order, including range-emptiness checks and generic Region/file bounds.

The compatibility reader may use a physical prefix scan for one exact logical
key, provided it verifies the full physical-key length and `UserMeta.start_ts`.
That local rule does not make physical range scans or generic split ownership
correct.

Until the replacement below is active, CSE must not use an EXTRA_CF physical
range miss to enable `skip_constraint_check`.

## Prefix-Safe Replacement

Do not add another `raw_key || timestamp_transform` variant. A correct format
must use a transaction-status domain whose physical grouping and shard bounds
are based on the complete logical key. The implemented replacement is a
dedicated CF with this storage contract:

- The physical key is the complete logical raw key, with no timestamp suffix.
  This keeps table and Region bounds in the existing `InnerKey` domain for
  arbitrary API v2 keys, including prefix-related keys.
- The LSM version is the replicated Raft/SnapVersion, not `start_ts` or
  `commit_ts`. Transaction timestamps remain in the value. This avoids
  dropping a late rollback merely because its TSO is lower than a status that
  was applied earlier.
- A Raft batch that contains more than one status for the same logical key must
  group those statuses in one versioned value or assign a deterministic,
  collision-free in-batch order. Equal LSM versions must never silently
  overwrite a status.
- Readers inspect all visible LSM versions for the exact physical key and make
  conflict decisions from the status timestamps in each value.
- Generic `Value.version` TSO pruning and GC do not apply to this CF. Table
  pruning needs a separate status-TS property, and compaction GC must inspect
  Rollback `start_ts` or Commit `commit_ts` in the value, matching the legacy
  status record's MVCC timestamp.

An alternative is to fold Lock/Rollback status back into WRITE_CF with an
explicit record kind and TiKV-compatible overlapped-rollback handling.

A dedicated domain is required for a rolling migration. A new plain-key record
inside the existing EXTRA_CF can collide with a legacy shorter key's
`raw_key || timestamp`, so a value-format marker alone is insufficient.

The Raft-controlled rollout provides:

1. read-old/read-new support on every replica;
2. a cluster feature gate before any new-format write;
3. split, merge, flush, compaction, GC, backup/restore, and downgrade guards;
4. a full major compaction that emits an idempotent, replicated drain proof;
5. continued old-format reads after drain, preserving restore compatibility.

## Prefix-safe format activation

Activation is deliberately not automatic at process startup. First deploy a
binary and remote compactor that support four-CF files to every Store. Then call
the following authenticated status-server endpoint on every Store:

```bash
curl -X POST http://127.0.0.1:20180/txn-status/activate-v1 \
  -H 'content-type: application/json' \
  -d '{"all-readers-support-v1":true}'
```

Use `keyspace-id` to scope one keyspace. The operation is idempotent. A follower
reports `not-leader`; invoke every Store and retry until every local replica
reports `already-active`. Before proposing activation, the endpoint enumerates
every non-TiFlash Store from PD. Each Store capability endpoint reports its
effective `compaction-request-version` and probes every remote compactor
registered on that Store. Activation requires an exact v1 transaction-status
capability and v4 compactor protocol from every Store and worker. An old,
misconfigured, or unreachable reader fails activation with HTTP 412. The
request flag is still an explicit operator confirmation that the deployment is
complete; it does not replace these online checks.

A v4 remote compactor accepts v3 requests during the worker-first rolling
upgrade because those requests can reference only the original three CFs. Its
capability endpoint still reports v4, and activation requires that exact report
before any Store may create four-CF data. Active/Drained shards and requests
that carry CF3 or a drain proof are always labelled v4; a v3-labelled request
with those fields fails closed at the worker.

Activation records a Raft/SnapVersion boundary per Region. Later writes use the
prefix-safe CF, while historical replay at or before the boundary remains
legacy. Split remains blocked until a full major compaction removes all legacy
status records and persists the `Drained` proof. A committed split copies the
split-time `Legacy` or `Drained` state into every child property. Metadata and
KvEngine apply validate that replicated payload instead of reconstructing the
past from the current shard property; a later merge or restore may already
have reopened the parent to `Active` when the split is replayed. In that case
children remain `Active`, preserve all possible legacy files, and require a new
drain proof rather than inheriting the stale `Drained` proof. Child SnapVersions
likewise use the split payload's snapshot `base_version`, not a
later rebased live parent. The state machine is:

```text
Legacy -> Active { activation_version }
       -> Drained { activation_version, drained_version }
```

Before `Drained`, partial snapshots, native BR restore, unloaded-table loading,
and historical split replay conservatively retain every L0 that may contain
EXTRA_CF and every stable EXTRA_CF SST. Range maintenance rewrites those files
and classifies status records by the logical key obtained after removing the
fixed timestamp suffix. Physical file bounds become authoritative again only
after the replicated drain proof.

## Upgrade History

1. **Phase 1 (PR #4464)**: Deployed read-both + write-legacy across all clusters.
2. **Phase 2**: Write default switched to `encode_extra_txn_status_key_desc`.
   Dual-format read logic was preserved for historical data compatibility.
3. **Phase 3 (current)**: Reader-first activation moves later status writes to
   the prefix-safe `txn_status` CF. A durable major-compaction proof drains the
   unsafe EXTRA_CF history before split is re-enabled.

## Build

- `cargo build -p tikv-server`

## Notes

- Activation changes the on-disk format for future transaction-status writes
  from a three-CF L0 to a four-CF L0.
- Keep activation behind the explicit reader-first rollout check. Older TiKV
  binaries and remote compactors that cannot read four-CF L0 files are not
  valid downgrade targets after activation.
- Rewriting only the legacy timestamp suffix is not enough; both existing
  formats share the raw-key prefix-order defect.
