# KvEngine Agent Notes

This file scopes guidance to `components/kvengine/**`.

## What This Crate Is

`kvengine` is the key-value engine used by the cloud storage engine. It owns the KV write/read
path, memtable/flush/compaction behavior, MVCC-related logic, and integrates with DFS / IA
subsystems.

## Where To Look First

- `components/kvengine/src/engine.rs`: main engine implementation.
- `components/kvengine/src/read.rs`, `components/kvengine/src/write.rs`: read/write paths.
- `components/kvengine/src/flush.rs`, `components/kvengine/src/compaction.rs`: persistence and
  compaction.
- `components/kvengine/src/mvcc.rs`: MVCC helpers.
- `components/kvengine/src/limiter.rs`: rate limiting / throttling.
- `components/kvengine/src/error.rs`: crate error types.

## Build / Test

- Build only this crate: `cargo build -p kvengine`.
- Unit tests: `cargo test -p kvengine`.
- One test: `cargo test -p kvengine <test_name>`.
- Failpoint-enabled builds (when adding/changing failpoints): `FAIL_POINT=1 make build`.

## Change Guidelines

- Treat the read/write path as performance-critical: avoid unnecessary allocations and copies,
  and prefer streaming/iterators over buffering large values.
- Keep on-disk / remote formats backward compatible unless the change is explicitly gated and
  coordinated across the stack.
- Prefer existing error conventions in `components/kvengine/src/error.rs` and propagate with `?`.
- When adding new configuration knobs, update `components/kvengine/src/config.rs` and ensure the
  knob is surfaced/validated consistently.

