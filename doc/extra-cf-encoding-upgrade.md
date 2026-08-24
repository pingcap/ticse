# EXTRA_CF Encoding Upgrade (Two-Phase Rollout)

This repository supports **two EXTRA_CF key encodings** for transaction status records:

- **Legacy**: `raw_key + BigEndian(start_ts.reverse_bits())`
- **New**: `raw_key + BigEndian(!start_ts)` (TiKV-style `encode_u64_desc`)

Reads are **backward-compatible** (they try both encodings).

Current write behavior:
- `encode_extra_txn_status_key` uses the **new** TiKV-style descending encoding.
- Read path remains backward-compatible with both legacy and new encodings.

Both encodings append a timestamp directly to the raw user key. They are not
order-preserving when one raw key is a prefix of another. Exact-key readers
must verify the complete physical-key length, and a physical EXTRA_CF range
miss must not be used to prove that a logical transaction range is empty.

## Transitional Safety Gates

Until legacy EXTRA_CF status records have a durable drain proof:

- optimistic prewrite keeps constraint checks enabled instead of relying on an
  EXTRA_CF range-emptiness optimization;
- exact-key readers skip prefix-neighbor records and count them in
  `tikv_storage_extra_cf_prefix_neighbor_skipped_total`;
- internal API v2 transaction-keyspace splits are rejected at scheduling,
  validation, and replay/apply preprocessing;
- exact API v2 keyspace-boundary splits remain allowed so keyspace
  provisioning can still isolate whole keyspaces;
- split denials are counted in
  `tikv_rfstore_legacy_extra_cf_split_denied_total`, labeled by phase.

`raftstore.allow-legacy-extra-cf-split` defaults to `false`. Enabling it is a
cluster-wide transition, not an ordinary per-Store tuning change. Before
enabling it, stop split scheduling, prove that legacy status records are
drained or every affected key domain is prefix-free, update every Store, and
only then resume split scheduling. A durable replicated drain state should
replace this operational switch in the long-term migration design.

## Upgrade History

1. **Phase 1 (PR #4464)**: Deployed read-both + write-legacy across all clusters.
2. **Phase 2 (current)**: Write default switched to `encode_extra_txn_status_key_desc`.
   Dual-format read logic preserved for historical data compatibility.

## Build

- `cargo build -p tikv-server`

## Notes

- Switching write default to the new format changes **on-disk key encoding** for
  future `EXTRA_CF` writes.
- Keep the write switch guarded by a cluster-wide rollout check: only switch
  after all TiKV servers run a version that can decode both encodings.
- A later cleanup release can optionally add a migration job to rewrite legacy keys.
