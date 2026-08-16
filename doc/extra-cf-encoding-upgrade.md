# EXTRA_CF Encoding Compatibility And Replacement

This repository supports **two EXTRA_CF key encodings** for transaction status records:

- **Legacy**: `raw_key + BigEndian(start_ts.reverse_bits())`
- **Current**: `raw_key + BigEndian(!start_ts)` (TiKV `encode_u64_desc` suffix)

Reads are **backward-compatible** (they try both encodings).

Current write behavior:
- `encode_extra_txn_status_key` uses the **current** descending-suffix encoding.
- Read path remains backward-compatible with both legacy and current encodings.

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

## Required Replacement

Do not add another `raw_key || timestamp_transform` variant. A correct format
must use a transaction-status domain whose physical grouping and shard bounds
are based on the complete logical key. The preferred design is a dedicated CF
with this storage contract:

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
  status timestamps in the value.

An alternative is to fold Lock/Rollback status back into WRITE_CF with an
explicit record kind and TiKV-compatible overlapped-rollback handling.

A dedicated domain is required for a rolling migration. A new plain-key record
inside the existing EXTRA_CF can collide with a legacy shorter key's
`raw_key || timestamp`, so a value-format marker alone is insufficient.

The rollout must be Raft-controlled and include:

1. read-old/read-new support on every replica;
2. a cluster feature gate before any new-format write;
3. split, merge, flush, compaction, GC, backup/restore, and downgrade coverage;
4. an online rewrite with durable progress and idempotent replay;
5. removal of old reads only after the downgrade floor and residue count prove
   that no legacy records remain.

## Upgrade History

1. **Phase 1 (PR #4464)**: Deployed read-both + write-legacy across all clusters.
2. **Phase 2 (current)**: Write default switched to `encode_extra_txn_status_key_desc`.
   Dual-format read logic preserved for historical data compatibility.
3. **Replacement required**: Move transaction status out of the raw-key-plus-
   suffix domain before arbitrary API v2 prefix keys are considered supported.

## Build

- `cargo build -p tikv-server`

## Notes

- Switching write default to the new format changes **on-disk key encoding** for
  future `EXTRA_CF` writes.
- Keep the write switch guarded by a cluster-wide rollout check: only switch
  after all TiKV servers run a version that can decode both encodings.
- Rewriting only the legacy timestamp suffix is not enough; both existing
  formats share the raw-key prefix-order defect.
