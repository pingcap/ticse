# OPUS: Refactor Packed-To-Iceberg Boundaries

This round was a cleanup pass over `components/packed_to_iceberg`, not a new
feature. The intent was to make the existing packed-backup-to-Iceberg path
easier to reason about before more scale-out work lands.

## What Changed

- Production free-function logic was moved behind domain methods, extension
  traits, or small helper types local to the crate.
- `PackedExportContext` became the single I/O entry point for scanning,
  object-store reads/writes, parquet writes, metadata writes, and publish
  operations.
- The context itself is no longer cloned or wrapped in `Arc`; shared scanner
  access uses an internal `PackedExportIo` handle instead.
- Metadata and parquet code now use official `iceberg::spec` types directly
  where the value is an Iceberg concept.
- Local wrappers that duplicated Iceberg concepts were removed.
- Static-only and oneshot helper shapes were reduced in favor of methods on
  the relevant domain values.
- Long functions in the component were split; the function-size inventory now
  reports no functions over 100 lines.

## Notes For Future Work

- `PackedExportContext` is intentionally the only place that should perform
  real-world I/O. New publish or scan paths should be added as context methods,
  while non-context types should stay in-memory and deterministic.
- Local value types should remain only when they describe TiDB export state.
  If a value is already represented by `iceberg::spec`, use the spec type
  directly.
- Avoid adding helper structs that only exist as namespaces. If a helper has
  state, it should have more than one meaningful self-using method unless it is
  a real domain value returned to callers.

## Verification

- `make format` passed.
- `make clippy` passed.
- The function-size audit reported no functions over 100 lines in
  `components/packed_to_iceberg/src`.
- Tests were not run during this refactor pass, matching the stated constraint
  to avoid tests before the refactor goals were met.
