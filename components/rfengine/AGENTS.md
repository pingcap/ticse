# RfEngine Agent Notes

This file scopes guidance to `components/rfengine/**`.

## What This Crate Is

`rfengine` is the Raft log engine used by `rfstore` for persisted raft log storage. It owns
log-batch encoding, on-disk layout/manifest, iteration, compaction, and the background workers
that interact with local disk and DFS.

## Where To Look First

- `components/rfengine/src/engine.rs`: core engine APIs and state.
- `components/rfengine/src/log_batch.rs`, `components/rfengine/src/write_batch.rs`: write formats.
- `components/rfengine/src/manifest.rs`: on-disk metadata.
- `components/rfengine/src/iterator.rs`: read/scan behavior.
- `components/rfengine/src/compact_worker.rs`: compaction scheduling.
- `components/rfengine/src/config.rs`: engine configuration.

## Build / Test

- Build only this crate: `cargo build -p rfengine`.
- Unit tests: `cargo test -p rfengine`.
- Cross-component integration coverage often lives in `test_rfstore`:
  `cargo test -p test_rfstore`.
- Failpoint-enabled builds (when adding/changing failpoints): `FAIL_POINT=1 make build`.

## Storage / Compatibility Rules

- Assume log/manifest formats are durable interfaces: keep backward compatibility unless a
  breaking change is explicitly gated and coordinated.
- Be careful with fsync / durability assumptions and error handling on IO boundaries.
- Avoid long blocking work on async executors; prefer existing worker patterns in this crate.
- Keep memory use bounded for batching and iteration.

