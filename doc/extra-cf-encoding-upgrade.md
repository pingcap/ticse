# EXTRA_CF Encoding Upgrade (Two-Phase Rollout)

This repository supports **two EXTRA_CF key encodings** for transaction status records:

- **Legacy**: `raw_key + BigEndian(start_ts.reverse_bits())`
- **New**: `raw_key + BigEndian(!start_ts)` (TiKV-style `encode_u64_desc`)

Reads are **backward-compatible** (they try both encodings). Writes are controlled by the
Cargo feature `old_extra_cf_encoding` (legacy writer). The default build writes the new
encoding.

## Recommended Upgrade Strategy

Use a two-phase rollout to avoid missing `EXTRA_CF` records during upgrade.

1. **Phase 1 (transitional binary: read-both, write-legacy)**
   - Build and deploy binaries **with** `old_extra_cf_encoding`.
   - This ensures all nodes can read historical data while continuing to write the legacy format.

2. **Phase 2 (new writer: read-both, write-new)**
   - After all nodes are upgraded to Phase 1, rebuild and deploy binaries **without**
     `old_extra_cf_encoding` (the default).
   - New writes will use the new encoding, while reads remain compatible with old data.

## Build Examples

- Legacy writer:
  - `cargo build -p tikv-server --features old_extra_cf_encoding`

- New writer:
  - `cargo build -p tikv-server`

## Notes

- This switch changes the **on-disk key encoding** for new writes in `EXTRA_CF`.
- A later cleanup release can optionally add a migration job to rewrite legacy keys.
