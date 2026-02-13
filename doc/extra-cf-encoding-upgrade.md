# EXTRA_CF Encoding Upgrade (Two-Phase Rollout)

This repository supports **two EXTRA_CF key encodings** for transaction status records:

- **Legacy**: `raw_key + BigEndian(start_ts.reverse_bits())`
- **New**: `raw_key + BigEndian(!start_ts)` (TiKV-style `encode_u64_desc`)

Reads are **backward-compatible** (they try both encodings).

Current write behavior:
- `encode_extra_txn_status_key` uses the **legacy** encoding by default.
- There is **no** compilation flag for switching EXTRA_CF write encoding.

## Recommended Upgrade Strategy

Use a two-phase rollout to avoid missing `EXTRA_CF` records during upgrade.

1. **Phase 1 (transitional binary: read-both, write-legacy)**
   - Deploy this version cluster-wide.
   - All nodes can decode both formats while continuing to write legacy keys.

2. **Phase 2 (new writer: read-both, write-new)**
   - After all nodes complete Phase 1, switch the write-path default from
     `encode_extra_txn_status_key_revbits` to `encode_extra_txn_status_key_desc`
     in code.
   - Keep dual-format read logic to preserve compatibility with historical data.

## Build

- `cargo build -p tikv-server`

## Notes

- Switching write default to the new format changes **on-disk key encoding** for
  future `EXTRA_CF` writes.
- Keep the write switch guarded by a cluster-wide rollout check: only switch
  after all TiKV servers run a version that can decode both encodings.
- A later cleanup release can optionally add a migration job to rewrite legacy keys.
