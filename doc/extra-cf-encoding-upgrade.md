# EXTRA_CF Encoding Upgrade (Two-Phase Rollout)

This repository supports **two EXTRA_CF key encodings** for transaction status records:

- **Legacy**: `raw_key + BigEndian(start_ts.reverse_bits())`
- **New**: `raw_key + BigEndian(!start_ts)` (TiKV-style `encode_u64_desc`)

Reads are **backward-compatible** (they try both encodings). Writes are controlled by the
Cargo feature `new_extra_cf_encoding`.

## Recommended Upgrade Strategy

Use a two-phase rollout to avoid missing `EXTRA_CF` records during upgrade.

1. **Phase 1 (transitional binary: read-both, write-legacy)**
   - Build and deploy binaries **without** `new_extra_cf_encoding`.
   - This ensures all nodes can read historical data while continuing to write the legacy format.

2. **Phase 2 (new writer: read-both, write-new)**
   - After all nodes are upgraded to Phase 1, rebuild and deploy binaries **with**
     `new_extra_cf_encoding`.
   - New writes will use the new encoding, while reads remain compatible with old data.

## Build Examples

- Legacy writer:
  - `cargo build -p tikv-server`

- New writer:
  - `cargo build -p tikv-server --features new_extra_cf_encoding`

## Notes

- This switch changes the **on-disk key encoding** for new writes in `EXTRA_CF`.
- A later cleanup release can optionally add a migration job to rewrite legacy keys.
